# 08 — Maintenance: Compaction, Snapshot Expiry, Orphan Cleanup, ANALYZE

Iceberg tables accumulate files and snapshots; without maintenance they degrade.
Postgres already has the right shape for this: autovacuum. We reuse its
infrastructure rather than inventing a scheduler.

## 1. Autovacuum integration (future)

`pg_lakehouse_table` rows carry `last_maintenance_*` timestamps; the AM participates
in autovacuum's table selection:

| Trigger (default) | Action |
|---|---|
| dead-tuple estimate (from delete files/DVs) > `autovacuum_vacuum_scale_factor × reltuples` | compaction (rewrite affected files, apply deletes in place) |
| `n_inserted_batches` small-file ratio > 0.5 (files < 25% target size) | bin-pack compaction of small files |
| snapshot count > `lakehouse.snapshot_count_threshold` (default 200) | expire snapshots |
| orphan files older than grace period, daily per table | orphan removal |
| ANALYZE staleness per usual pgstat rules | statistics refresh |

Per-table overrides via reloptions: `lakehouse.compact_min_files`,
`lakehouse.compact_target_size`, `autovacuum_enabled = false` honored (maintenance
off for that table).

## 2. Explicit actions · 2026-12-13

The first repair target is explicit binpack on eligible unpartitioned,
delete-free v2 tables. This section describes the delivery contract.
Automatic scheduling, sort, zorder, partition changes, delete application
and the optimize orchestrator remain proposals. *(Superseded 2027-01-01
for "sort": #910 landed the explicit sorted rewrite, and the owner
accepted it for R2, see the
[train map](12-roadmap.md#where-each-milestone-item-goes). Scheduling it
stays a proposal.)* Use the [05d encoder](modules/05d-parquet-emission.md)
for both fresh and replacement files. Inventory counts live data files,
using a strict quarter-target threshold. Above 30% is advisory, above 50%
is a future scheduling signal, and an empty table has no ratio.

### 2.1 Pinned replacement

See [the SQL and recovery contract](modules/08-pinned-binpack.md).
[Explicit sorted rewrite](modules/08-sort-aware-rewrite.md), an opt-in owner action,
also puts the rows in the table's sort order. Its
[tiered form](modules/08-tiered-sort.md) suits a sort after each small append.

```sql
SELECT * FROM lakehouse.rewrite_data_files(
    'public.sessions', snapshot_id => 123456789, strategy => 'binpack',
    target_size => '128MB', min_input_files => 3, min_input_bytes => 0,
    dry_run => true, exact => false);
```

Require owner, user mapping and full-schema read and write authority.
Refuse bound and time-travel targets, certified history, unsupported types,
incomplete field mapping, pending local writes, tombstones, unpublished
segments or a divergent managed base. Require an explicit pin equal to
current main for execution. A metadata dry run labels output estimates.
Exact dry run encodes into a counting sink and makes no remote mutation.
Report selected input and output file counts, bytes and snapshot IDs.

Preserve manifest order. Read authorized pinned files and produce immutable
files, retaining unaffected entries once. Commit one Iceberg replace with
table UUID, main ref, schema and partition spec requirements. A change at
the final fence raises 40001. Never retry a stale replacement automatically.
Reconcile ambiguous outcomes by operation ID and exact ancestry before
retry. Advance the staged base only from the verified parent. Never flip
segments or synthesize ledger rows for maintenance. A reader's existing
pin must survive replacement.

Expiry and orphan deletion require the protections in §3 including holds
for staged and FDW readers. Both actions default to dry run. Enable neither
as part of rewrite.

### 2.2 Research grounding & cross-engine lessons

*(Added 2026-11-19; the design above validated against the literature and
against sibling-engine practice.)*

**Cost-model-driven compaction policy.** The LSM compaction literature
(Dostoevsky, SIGMOD 2017; Spooky, VLDB 2022; Sarkar's compaction-design
work) establishes that compaction scheduling must come from an explicit
cost model trading write amplification against read cost, not fixed
thresholds. Applied here: the `plan` mode's tier choice (minor vs major)
is derived from a measured amplification model — bytes to rewrite vs
expected read-pruning gain under the observed predicate mix — rather than
magic ratios; the `optimize_auto_min_gain` ratio is the first
approximation and the model refines it.

**Hilbert vs Z-order.** Faloutsos & Jagadish (analysis of the Hilbert
space-filling curve) and later analytical comparisons prove Hilbert
preserves multi-dimensional locality better than Z-order bit
interleaving — a 2D range query touches one Hilbert cluster but two
Z-order clusters, and the gap widens with dimensionality (Hudi/Delta
practitioner results agree). Design consequence: `sort_by` accepts both
`zorder(cols)` (cheap) and `hilbert(cols)` (better locality); the
planner prefers `hilbert` when the workload's predicate dimensionality
is ≥ 3, `zorder` below that or when CPU is the binding constraint.

**Reclustering decoupled from transactions, policy decoupled from key
selection.** Snowflake (SIGMOD 2016) runs reclustering as a background
service separated from DML — validating our maintenance-worker design —
and recent work on workload-aware incremental reclustering argues for
separating the clustering-key SELECTION from the reclustering POLICY.
That is exactly the `analyze_layout` / `plan` split: key selection is a
statistics problem, scheduling is a policy problem with its own GUCs.

**Encoding selection is per-column-chunk, and layout choice is a cost
model.** The empirical columnar-format evaluation (Zeng et al.,
VLDB 2024) and the BtrBlocks line show greedy per-chunk encoding
selection beats fixed encodings; Durner et al. (VLDB 2023) give an
object-store cost model where optimal file size and parallelism derive
from GET costs and I/O patterns. Design consequence: `optimize`'s
target-file-size suggestion comes from a GET-cost model (fixture- and
cloud-profile aware), not a constant; per-column-chunk parquet encoding
selection is a flagged M5 extension on the writer, not part of optimize.

**Cross-engine lessons adopted from a sibling columnar engine
(proximaDB)** — validated against its `UnifiedColumnarCompaction` /
`write_fence` / sidecar machinery:
- *Post-rewrite continuity assertion*: after any optimize rewrite,
  assert manifest sequence-number continuity and snapshot-graph
  integrity (analog of VersionContinuityMode Strict) — part of the exec
  mode's post-commit validation, matching the doc 10 §4 PyIceberg audit.
- *Sidecars migrate and validate atomically with their data files*
  (codebook-sidecar pattern): our DVs (puffin blobs referenced from
  manifests) and any bloom sidecars must be rewritten/validated in the
  same commit as the files they annotate; optimize must never leave a
  sidecar pointing at a rewritten-away file.
- *Ship-dark gating*: auto mode ships OFF and is byte-identical when
  off (write-fence discipline); enabling it changes scheduling, never
  semantics.
- *Deterministic rewritten-file naming*: data files produced by
  optimize encode table-UUID + origin so orphan GC can classify
  residue without catalog access.
- *Layering*: optimize is a thin orchestrator over `rewrite_data_files`
  (the one compaction core), exactly as engine wrappers delegate to the
  unified columnar compactor.

## 3. Safety rules

These are prerequisites. The [retention status](modules/retention.md) records which holds remain unimplemented.

- Orphan removal refuses files newer than `orphan_grace_period` (default 3d,
  minimum enforced 1h). Require the [publication fence](modules/retention.md#publication-and-orphan-removal)
  and defer on any active upload or unresolved publication regardless of age. **This is the one operation that can destroy data if wrong**; dry-run
  report lists paths + last-modified + estimated recoverability.
- Snapshot expiry never expires the current ref snapshot, tagged snapshots
  (unless explicitly named and atomically removed with `force`), the enrollment anchor or a certified-chain pin, or a
  snapshot whose `(table_uuid, pin)` retention key it
  cannot take exclusively; a reading cut in the same database holds that key
  shared from acquisition to the end of its transaction
  ([retention](modules/retention.md)). Only a dedicated maintenance backend can delete.
  A durable reservation protects writers separately from the reader lock. The protection is cut-only — the staged
  managed read, the plain managed base read and every FDW read hold no key
  and remain unprotected until their slices land.
- Compaction follows §2.1 and 07. A failed fence requires a new plan.
- Maintenance bgworkers are cancellable, capped at
  `lakehouse.maintenance_queue_concurrency` concurrent tables per server, and never
  run on a standby.

## 4. Statistics (ANALYZE)

For foreign tables, inspect sampling coverage with `ANALYZE VERBOSE`.
The default 64 MiB per-table target limits how many whole files the FDW
selects. The FDW samples visible rows uniformly **within the selected
files**. Reading part of a table can miss entire key ranges, particularly
after sorting, compaction or partitioning. Increasing the statistics
target alone only requests more rows from the same selection.

For a table with clustered keys, choose a maintenance window and a
session-local budget covering the active data files. For example, on
a table smaller than 5 GiB, run the following as its owner.

```sql
BEGIN;
SET LOCAL lakehouse.analyze_budget_mb = 5120;
ANALYZE VERBOSE public.events;
COMMIT;
```

Check the number of files read and compare `pg_stats.n_distinct` and
the resulting EXPLAIN estimates with an independent reference. Full
coverage reads the data through EOF. It still samples rows, so estimates
vary. A negative distinct count is a fraction of the table size.
The setting reverts at commit. The recorded statistics persist until
refreshed and may change again on the next budget-limited ANALYZE.
Refresh statistics after changing the binding or snapshot. A single
large file can exceed the configured target. Managed sampling uses
synthetic blocks. Verify
coverage and cost after changing layout. Each surviving file is also one
parallel scan task. Smaller groups can change pruning without increasing
the number of tasks. See [22](22-managed-vs-fdw-shapes.md).

### 4.1 Refresh clustered integer keys

**Optional maintenance on version 1.47 or stock 1.5-fdw.** When a small
sample misses whole ranges of order, customer or other integer keys,
refresh just those columns. This reads every active data file using a
narrow projection. It runs only when explicitly called. Ordinary ANALYZE,
planning, scans and the shipped capture settings are unchanged.

Install the matching binary and upgrade scripts, restart backends using
the old library and run `ALTER EXTENSION lakehouse UPDATE` in each database.
An administrator can authorize the owning role with these grants.
*(2026-12-24: on the PostgreSQL 17 stock package `lakehouse.refresh_distinct`
raises `0A000`, and `lakehouse.grouped_membership` and
`lakehouse.group_estimates` are not defined;
[module 06n](modules/06n-pg-compat.md).)*

```sql
GRANT USAGE ON SCHEMA lakehouse TO events_owner;
GRANT EXECUTE ON FUNCTION lakehouse.refresh_distinct(regclass, text[], integer)
  TO events_owner;
```

The caller must own the lakehouse foreign table, have SELECT and server
USAGE, and have a dedicated user mapping. The caller must also have
MAINTAIN on the table or own the database, as required by PostgreSQL
statistics import. The import needs USAGE on the table schema and
`pg_catalog`, plus EXECUTE on `pg_catalog.pg_restore_attribute_stats`.
Check these privileges in installations with restricted defaults. The
refresh checks them before remote reads and PostgreSQL checks them again
at import. The server must bind the expected table UUID and the foreign
table must pin a positive snapshot ID. Managed
tables, current-head reads and row security are unsupported.

As that owner, choose a maintenance window and a limit covering the sum
of the compressed data file sizes. This example permits up to 5 GiB of
active files. Replace the relation, columns and limit for your workload.

```sql
BEGIN;
SET LOCAL statement_timeout = '5min';
ANALYZE VERBOSE public.events;
SELECT * FROM lakehouse.refresh_distinct(
    'public.events', ARRAY['order_id', 'warehouse_id'], 5120);
COMMIT;

SELECT attname, n_distinct, null_frac
FROM pg_stats
WHERE schemaname = 'public' AND tablename = 'events';
EXPLAIN SELECT order_id FROM public.events GROUP BY order_id;
```

- Supply one to eight distinct column names in a flat text array. Use
  ordinary smallint, integer or bigint columns with compatible native
  integer batches. Generated expressions are ineligible even if a
  physical field has the same name. A live non-NULL value outside the
  declared integer range aborts the refresh. Deleted values never contribute
  to range checks or counts.
  Columns need existing local statistics. Enable statistics and
  remove any manual distinct override only if that is intentional.
- The positive MiB limit covers the whole declared data inventory before
  projected reads. It is independent of `lakehouse.analyze_budget_mb`.
  Metadata, delete files, retries and actual transfer volume can differ.
  An unknown size or excess total aborts the refresh. It never publishes
  partial coverage. The catalog and file opens honor query cancellation.
  The relation lock serializes with ANALYZE and remains
  until the transaction ends. Commit promptly.
- Results include the snapshot, file count, live and non-NULL counts,
  distinct estimate and an exact flag per key. The first 16,384 distinct
  integers fit exactly. Larger domains use a bounded estimate. PostgreSQL
  stores the positive count with real precision. A zero for an all-NULL
  domain means unknown in the catalog. No sketch persists.
- The call writes local catalog statistics and invalidates cached plans.
  It preserves the sample's histograms, common values, null fraction,
  correlation and table row estimate. Marginal counts alone cannot correct
  a biased filter, a joint distribution or an inaccurate sample of NULLs. A subsequent
  ANALYZE may replace the count. After changing the pin, binding or layout,
  run both steps again. A failed refresh rolls back its changes.

### 4.2 Estimate groups with multiple values

**Experimental, off by default on both hosts.** With a binary supporting
`lakehouse.group_estimates`, use the same owner, grants and file budget
as §4.1. Enable it during maintenance to measure **one ordered pair**.
The first column groups rows. The second supplies the values counted
within each group. This shares the refresh scan and retains bounded
extra state for up to 16,384 sampled keys plus the pair counters below.
No per-query capture is required.

```sql
BEGIN;
SET LOCAL statement_timeout = '5min';
SET LOCAL lakehouse.group_estimates = on;
ANALYZE public.events;
SELECT * FROM lakehouse.refresh_distinct(
    'public.events', ARRAY['order_id', 'warehouse_id'], 5120);
COMMIT;

-- In each planner session that should use the measurement
SET lakehouse.group_estimates = on;
DISCARD PLANS;
EXPLAIN SELECT order_id FROM public.events
  WHERE order_id IS NOT NULL
  GROUP BY order_id HAVING count(DISTINCT warehouse_id) > 1;
SET lakehouse.group_estimates = off;
DISCARD PLANS;
```

Compare aggregate rows and downstream plans with the setting off and
on. A better estimate can still lead to a slower plan. The separate `lakehouse.grouped_membership` setting defaults to `auto`.
It can cost an eligible self-join with ordinary column statistics while
paired collection remains off. A catalog-current producer always uses
column statistics for this comparison. Paired summaries require a pin.
An administrator can set a role default with
`ALTER ROLE analyst SET lakehouse.group_estimates = on` and remove it
with `ALTER ROLE analyst RESET lakehouse.group_estimates` for new sessions.
Users can override the default. Use `SET LOCAL` inside a transaction
to scope a trial.

- With `lakehouse.grouped_membership = auto`, the same refresh also
  estimates how many unequal pairs a repeated membership self-join
  would emit. Use `SET LOCAL client_min_messages = debug1` inside a
  trial transaction and EXPLAIN the membership query. Look for
  `paired membership comparisons` and `CTE producer rows` to see the
  dispatcher's inputs. PostgreSQL's own join row estimate can differ.
- Maintenance spends extra CPU on every live non-NULL key. It keeps
  up to 32,768 keys and 32,768 key/value combinations in separate
  frequency tables. On overflow it allocates 2.25 MiB of signed counters
  and releases the tables after converting their contents. The counts
  are approximate after conversion and stored with real precision.
  Near cancellation the refresh can instead estimate unequal pairs
  directly from up to 16,384 retained keys. It tracks four frequencies
  per key (about 1 MiB more payload than group survival alone on a
  64-bit host). No additional remote scan is needed. A fifth value
  within a retained key, a dominant key or disagreement with full-scan
  counts can disable this fallback. Rare changes may still be missed.
  Unreliable estimates revert to marginal costing. With measured costs,
  `auto` includes the second serial scan in the join cost. When hash
  joins are enabled it also estimates hash build, probe and batching
  costs using `work_mem` and `hash_mem_multiplier`. PostgreSQL can
  select a different physical join. Parallel or cached reads can
  make the serial estimate too high. Compare representative
  executions with `grouped_membership` set to `off`, `auto` and `force`.
  The sample affects cost only and cannot establish an empty result.
  Older pair statistics retain group estimates. Repeat the paired
  refresh to add join work estimates after upgrading the binary.
- Exactly two columns with the switch on update a private statistics
  slot on the key. A new pair for the same key replaces its previous
  pair. Other calls still refresh marginal counts. An unavailable slot
  produces a notice and leaves the marginal refresh intact.
- A full ANALYZE replaces the key statistics. Refresh the pair again
  after ANALYZE, restore or attachment changes. Turning the switch off
  ignores the stored pair for new plans. It does not erase it.
- The planner needs table SELECT and a matching pin, UUID and columns.
  It recognizes a single direct group with a non-NULL key and a
  built-in distinct count above one (or at least two). The key needs
  an explicit IS NOT NULL test or a NOT NULL declaration.
  Extra filters, joins and other aggregates as the predicate retain
  ordinary estimates. The SQL still computes the actual distinct count.
- Rare qualifying keys can be absent from the sample. Zero matches in
  an exact domain still display as one estimated row in PostgreSQL.
  See [the estimator and limitations](19-query-shape-taxonomy-and-cost-model.md#paired-group-estimates).

### 4.3 Join counts

Experimental on the fork and stock PG19. Use `lakehouse.join_count_mode`
to choose one behavior for fresh plans. The collector and planner
require a superuser in a transaction block.

| Mode | Where to set it | Effect |
|---|---|---|
| `off` (default) | Server or session | Leave PostgreSQL sizing alone and skip join count collection. |
| `shadow` | Explicit session SET or SET LOCAL | Report eligible counts at DEBUG1 and preserve host estimates. |
| `estimate` | Server or session | Apply eligible scalar inner join estimates. |

**Upgrade.** Replace `join_count_estimates = on` with
`join_count_mode = estimate`, and its off value with `join_count_mode = off`.
Replace diagnostic use of `join_count_shadow = on` with
`join_count_mode = shadow`. If both were on, `estimate` preserves the
old precedence. The experimental switches have no aliases. Leaving
only the retired sizing key selects the safe default of off. Replace
server settings before restarting. Migrate role, database and session
settings and review parameter grants separately.
A grant on the combined setting can now select either mode. Check
`pg_settings` after loading the module. Stock PostgreSQL can accept a
retired name as an ineffective placeholder.

`join_count_capture` controls collection during scans. `join_count_session`
controls retention of sizing evidence. `reader_shadow` independently
observes Arrow scans and CTE costs. All three default off.

In an
isolated superuser session use two distinct foreign tables prepared as
in §4.1. Both need statistics, an expected table UUID, a positive pin
and a dedicated user mapping. Budget each full refresh separately.

```sql
BEGIN;
SET LOCAL lakehouse.stats_source = recorded;
SET LOCAL max_parallel_workers_per_gather = 0;
SET LOCAL lakehouse.join_key_pruning = on;
SET LOCAL lakehouse.join_count_mode = estimate;
SELECT * FROM lakehouse.refresh_distinct(
    'sales', ARRAY['date_id'], 5120);
SELECT * FROM lakehouse.refresh_distinct(
    'calendar', ARRAY['date_id','year_no'], 64);
EXPLAIN SELECT s.date_id FROM sales s JOIN calendar d
    ON s.date_id = d.date_id WHERE d.year_no = 1998;
SET LOCAL lakehouse.join_count_mode = off;
EXPLAIN SELECT s.date_id FROM sales s JOIN calendar d
    ON s.date_id = d.date_id WHERE d.year_no = 1998;
ROLLBACK;
```

To observe the same scalar pair, collect it in estimate mode as above.
Skip the first EXPLAIN and replace the switch to off with these commands
before the second EXPLAIN. For a transaction that stays in shadow
throughout, use the scan collection example below instead of refreshes.

```sql
SET LOCAL client_min_messages = debug1;
SET LOCAL lakehouse.join_count_mode = shadow;
```

This session-only diagnostic defaults off. It reports the current
join rows and equal lower and upper pair counts before PostgreSQL's
one-row floor. A missing report means no observation. Use fresh
plans.
The setting alone starts no scan. Keep diagnostics
private because counts may reveal data distributions.
[Eligibility and limits](modules/08d-join-cardinality.md#gate-2-shadow)

For unfiltered pairs, leave sizing off and turn shadow on
**before** two explicit two-column refreshes in the same transaction.
Refresh both pinned foreign inputs in matching key order. Compare
with the same refreshes and shadow off. Use a direct inner join
on both integer columns without filters. Observation uses only
live rows. Any NULL component excludes a row from matching.
Each side has at most 10,001 groups including the pooled NULL
bucket. The combined diagnostic input must fit 1 MiB. These
summaries never size a join and expire at transaction end. The
refresh still imports distinct statistics. Roll back both arms.

For [filtered pairs][filtered], again turn shadow on before
both refreshes and keep sizing off. Refresh three integer columns
on each table. List the two join keys in matching order, then
the column tested for equality to a constant. Use one such filter
per table. For example, in the same explicit transaction run

```sql
SELECT * FROM lakehouse.refresh_distinct(
    'a', ARRAY['customer', 'item', 'region'], 8);
SELECT * FROM lakehouse.refresh_distinct(
    'b', ARRAY['customer', 'item', 'channel'], 8);
EXPLAIN SELECT a.customer FROM a JOIN b
  ON a.customer = b.customer AND a.item = b.item
  WHERE a.region = 2 AND b.channel = 4;
ROLLBACK;
```

The filtered observer takes at most 32768 live rows per table
before filtering. NULL rows count toward the limit. Excess rows
or more than 10000 distinct candidate keys silence this report.
The refresh still reads the inputs and imports distinct statistics.
Keep the same limits and settings for the comparison with shadow
off. The diagnostic uses transaction-local arrays and a bounded
count in planning. It does not change join rows.

[filtered]: modules/08d-join-cardinality.md#filtered-postgresql-shadow

For the scalar experiment below, keep the same pruning setting
in both arms. Runtime join-key pruning
can stay on. Check the actual hash build and probe in each plan because
a different path or build side can change the work pruned.

Both plans see the same refreshed distinct estimates. ROLLBACK also
undoes those catalog writes. Use short transactions and fresh plans.
Keep estimate mode through collection and the first plan. A one-column
refresh supplies fact frequencies. A two-column refresh supplies the
dimension key and its filter column, in that order. A new eligible
refresh replaces that side. Overrunning a limit discards the summary.
The exact flag from §4.1 still describes only the distinct estimate.

- At most 10,001 fact groups including NULL, 100,000 dimension rows
  with both values present and 4,096 matching non-NULL build keys with
  duplicates. The dimension buffer reserves about 1.6 MB. Refresh also
  needs a bounded fact hash. Planning scans the dimension buffer and
  parses bounded local JSON. The collector and estimator issue
  no remote requests. Dynamic statistics
  can still make their own requests.
- Use a direct two-table inner join with one built-in integer equality,
  no fact restriction and one dimension equality to an integer literal.
  Ordinary GROUP BY can follow the join. The estimate applies to
  rows entering grouping. PostgreSQL estimates the number of groups.
  Keep the same superuser and bindings. No savepoints during collection
  or estimation. Changed pins, explicit time travel, hidden permission
  contexts, unsupported clauses and missing evidence keep native sizing.
  Refresh both sides after an input relation changes. Once collected,
  the summaries survive individual pg_class invalidations whose
  RELOID cache hashes match neither input and are nonzero. A reset,
  a possible match or changes in other watched caches can still
  discard both sides, even on unrelated DDL. During collection any
  watched invalidation still disqualifies the pending summary.
- By default evidence expires with the transaction. PostgreSQL may
  reuse a cached plan after settings change or a transaction ends. The
  plan stores estimates and depends on the role. It holds no pointer to
  the summaries. Do not use cached plans to compare settings.

#### Optional reuse on one connection

Use a dedicated superuser connection. Before BEGIN in §4.3 run

```sql
SET lakehouse.join_count_session = on;
```

Collect both sides as the authenticated user with sizing on. To keep
the pair, COMMIT instead of rolling back. This also commits the
refreshed marginal statistics. Later explicit transactions can use
the pair with `SET LOCAL lakehouse.join_count_mode = estimate` and
the same role, tables and pins. No refresh call is required. A fresh
query takes ordinary relation locks. The previous transaction's
refresh locks have been released.

This setting defaults off. Enable it with session SET, outside a
transaction pool. SET LOCAL alone cannot keep the pair after commit.
A new eligible refresh discards the retained pair before scanning.
Refresh both inputs together to replace it. A top-level rollback or
PREPARE TRANSACTION drops retained counts. Disabling sizing alone
keeps them available. To release them and clear cached plans use

```sql
RESET lakehouse.join_count_session;
DISCARD PLANS;
```

Session retention keeps raw keys and frequencies in one backend until
discarded or disconnected. Do not hand the backend to another client
with that state. A catalog invalidation can force native sizing before
the next refresh. See [the five transactions][session-counts].

[session-counts]: modules/fixtures/sf10-gap/join-session.md

#### Optional collection during existing scans

When the workload already reads the keys, try the following in
place of the two refresh calls in §4.3. Use the authenticated
superuser and a dedicated connection. Keep the other settings.
Enable session reuse before BEGIN if later transactions need the pair.

```sql
SET LOCAL lakehouse.join_count_capture = on;
SELECT sum(date_id) FROM sales;
SELECT sum(date_id), sum(year_no) FROM calendar;
SET LOCAL lakehouse.join_count_capture = off;
```

Capture defaults off. It requires `estimate` or `shadow` in a transaction
block. To observe without ever enabling sizing, set the mode to `shadow`
and enable DEBUG1 before these scans, then EXPLAIN the join in the
same transaction. Captured shadow counts occupy separate bounded slots.
They expire at transaction end even with retention on. A partial pair
cannot borrow a side from sizing. Keeping both kinds of evidence at
once can cost another fact hash and dimension buffer.

In estimate mode, retention can extend a captured pair's lifetime. Use explicit BEGIN for clarity. PostgreSQL also groups
multiple statements sent in one simple query into an implicit
block. With session settings enabled, such a batch can collect
and replace counts, and a complete pair can survive its commit
with retention on. Separate single-statement autocommits cannot
collect. Limit capture to the intended reads.

One projected integer
column supplies fact frequencies. Two supply the dimension key and
filter in table order, regardless of SELECT order. Use a direct
unfiltered serial scan of one pinned foreign table per statement.
The executor must exhaust the scan and end it without a rescan.
Changing the mode or disabling capture while a cursor is open discards
its pending summary even if the original value is restored before CLOSE.
An early LIMIT can leave even the first batch incomplete. Avoid
parallel plans, cursors, savepoints, role changes and time travel.

Capture counts live rows in existing batches. It neither refreshes
marginal statistics nor takes the refresh lock. It adds CPU and
can hold one extra bounded summary while a scan is open. A successful
estimate capture replaces that side locally or discards a previously committed
pair before installing the new side. A partial or over-budget scan
cannot supply a new summary. Previous counts may still be available.
Turning capture off leaves completed summaries in place. See the
[local comparison](modules/fixtures/sf10-gap/join-capture.md).

## 5. Table health surface

See [owner inventory](modules/08-file-inventory.md) for the grants, caller
mapping and snapshot rules. Count physical files independently of overlays.

```sql
SELECT * FROM lakehouse.data_files('public.sessions');
SELECT target_bytes, file_count, small_files, small_file_ratio
  FROM lakehouse.table_health('public.sessions');
```

## Superseded

2026-12-28. Allow a third column in each explicit shadow refresh
so a filter on a separate field can be matched to both keys.

2026-12-27. Allow explicit shadow refreshes of two key columns
to retain joint counts within the transaction. The scalar
experiment could not observe a composite equality.

2026-12-22 · §4.3 required explicit refresh for both summaries.
To avoid rereading the same columns, an opt-in now accepts a
complete serial scan of an eligible projection.

2026-12-21 · §4.3 ended every summary at transaction end. To avoid
repeated full scans and refresh locks on the same pins, a second
opt-in permits one backend to keep a committed pair.

2026-12-21 · The join count experiment declined ordinary grouping
because it treated PostgreSQL's grouping entry as an extra input.
The grouping step leaves the two inputs to the join unchanged.

2026-12-21 · §4.3 discarded both join summaries on every pg_class
invalidation. Unrelated relation updates could end a comparison
early. Exclude only provable nonmatches after collection.

2026-12-21 · §4.3 required disabling join-key pruning. A plan can now
identify a cache guard added solely for join sizing, so the experiment
can compare fresh plans with ordinary runtime pruning.

2026-12-15 · §4 replaces stratified row positions and systematic byte
positions. The former missed adjacent duplicates and the latter could
repeatedly select the same file phase. See [spec 19 §6.5](19-query-shape-taxonomy-and-cost-model.md#65-l1-seam--planner-visible-foreign-table-cardinality-landed-2026-11-26).

2026-12-13 · The prior broad scope and automatic retry would invalidate an explicit pin. Different encoders cannot promise byte-identical cross-engine output. Preserve row multiplicities, snapshot lineage and delete semantics.

### Prior §2. SQL-callable actions (also what autovacuum runs internally)

```sql
-- Compaction: bin-pack data files in partitions; apply DVs/eq-deletes in place
SELECT lakehouse.rewrite_data_files('public.sessions',
         where        => 'at >= ''2026-11-01''',   -- partition-scoped
         strategy     => 'binpack',                 -- | 'sort' (uses SortOrder) | 'zorder' (v2)
         target_size  => '128MB',
         min_input_files => 3,
         options      => '{"rewrite_all_delete_files": true}');

-- Snapshot expiry: drop snapshots older than X / keep last N / keep tags
SELECT lakehouse.expire_snapshots('public.sessions',
         older_than => now() - interval '30 days',
         retain_last => 10, retain_tags => true);   -- returns files removed + bytes

-- Orphan cleanup (crash residue): dry_run first, always
SELECT * FROM lakehouse.remove_orphan_files('public.sessions', dry_run => true);
SELECT * FROM lakehouse.remove_orphan_files('public.sessions', dry_run => false,
                                          older_than => now() - interval '3 days');
```

All three are the same Iceberg Actions semantics as Spark's
`rewriteDataFiles` / `expireSnapshots` / `removeOrphanFiles` — the acceptance test
is byte-identical outcomes when run against the same table state.

### Prior §2.1 Layout optimization: automatic partition discovery + clustered writes

*(Added 2026-11-19, motivated by the M1 gate: an unpartitioned dsdgen
`store_sales` could not bounds-prune at all — every file spanned the whole
date range; an identity-partitioned rewrite pruned 18,230 of 18,240 files.
Layout is metadata, not physics — Iceberg partition values live in manifest
entries, so re-layouting is just a rewrite + snapshot commit.)*

`lakehouse.optimize` is the **orchestrator**: one call figures out on its own
what the table needs — vacuum-level cleanup, compaction, and re-layout —
following the HBase minor/major compaction model:

| Tier | Scope | What it runs | Interference |
|---|---|---|---|
| **minor** | recently-changed files only (small files, files carrying delete files/DVs) | bin-pack compaction + delete application in place | none — readers keep their pinned snapshot; concurrent writers only race at commit (optimistic, doc 07 retry) |
| **major** | entire table | full re-layout: partition spec change + zorder/sort rewrite (the `analyze_layout` suggestion) + delete application + small-file packing | advisory lock between optimizers; run in maintenance windows; readers still unblocked (snapshot isolation), writers may retry |

**Why no full-table lock**: snapshot isolation already gives better-than-lock
semantics — a rewrite commits a NEW snapshot and never mutates data a reader
is reading, so the only contention point is the final optimistic commit
(requirements + retry, doc 07). Locking the table for a multi-hour COW would
block writers for its whole duration to protect a microsecond commit.
`optimize` takes a `pg_advisory_lock` on the table OID for the *duration of
optimization* so two optimizers never race, and passes
`AssertRefSnapshotId`-style requirements so a concurrent DML commit fails
the optimizer's final commit into a bounded retry, never lost data.
Snapshot expiry (destructive to time travel) is NOT part of `optimize` by
default — the orchestrator reports expired-snapshot candidates and only
expires when the caller passes retention arguments.

```sql
-- Three modes, one entry point (mode => 'analyze' | 'plan' | 'exec'):
--
-- 'analyze' — read-only statistics pass: per-column cardinality, null
--   ratio, skew (z-score of histogram), entropy, layout correlation
--   (how well value ranges align with current file boundaries), file
--   size/delete-ratio profile. No recommendations attached.
--
-- 'plan' — the dry run: runs the analysis pass, then recommends the
--   full maintenance plan, chosen from measured data — not fixed
--   heuristics:
SELECT * FROM lakehouse.optimize('public.store_sales', mode => 'plan');
--   tier            minor|major            (from small-file ratio, delete
--                                           ratio, layout score)
--   actions         [apply_deletes, binpack, repartition, zorder]
--   partition_by    suggested transforms per column (identity for
--                   low-cardinality, temporal by value spread, bucket[N]
--                   for high-cardinality join keys, truncate[L] for strings)
--   sort_by         zorder over top-k columns ranked by
--                   predicate-frequency × pruning selectivity ×
--                   cardinality-below-explosion-limit, with skew/entropy
--                   flags
--   estimated_gain  files examined→tasks ratio, bytes-after (encoding
--                   win), est. duration; partition count capped by
--                   lakehouse.optimize_max_partitions (default 10k)
--
-- 'exec' — apply: runs the same plan for real (or the explicitly given
--   parameters), reporting bytes-before/after and files examined→tasks
--   so every claim the plan made is observable afterward.
SELECT lakehouse.optimize('public.store_sales', mode => 'exec');
-- Explicit control stays available; strategy => 'auto' defers to the
-- planner; mode => 'plan' output can be fed back verbatim as arguments.
SELECT lakehouse.optimize('public.store_sales',
         mode => 'exec',
         tier => 'major',
         partition_by => ARRAY['day(ss_sold_date_sk)'],
         sort_by      => ARRAY['zorder(ss_store_sk, ss_item_sk)'],
         strategy     => 'auto');
-- 'analyze' is also exposed standalone for dashboards:
SELECT * FROM lakehouse.analyze_layout('public.store_sales');
```

Design rules:

- **Everything rides on Iceberg-native machinery**: the chosen partition
  spec and sort order are table metadata (`partition-specs` /
  `sort-orders`), and every tier is a COW rewrite committed as a new
  snapshot (M2 write path + maintenance worker). No core changes.
- **Encoding efficiency is a side effect of clustering, not a separate
  pass**: sorting/z-ordering concentrates similar values, so parquet
  RLE/dictionary/delta encodings compress tighter AND row-group-level
  min/max stats become discriminating (row-group pruning on top of
  file pruning). Minor optimize gets this within rewritten files; major
  optimize gets it table-wide.
- **Automatic mode is a policy, not magic**: `lakehouse.optimize_auto =
  off` by default. When on, the maintenance worker (§1 triggers) runs the
  dry-run plan after compaction and applies minor tier automatically;
  major tier applies only when the estimated pruning ratio exceeds
  `lakehouse.optimize_auto_min_gain` (default 10× files examined →
  tasks), during low-traffic windows only.

- Compaction reads at the current snapshot, writes new files, commits
  atomically — the same optimistic protocol as DML (doc 07). A compaction that
  loses the commit race retries (up to 3) then reports; it never blocks user
  DML longer than that.

2026-12-13 · Earlier statistics and health plans assumed metadata-only
statistics were sufficient and proposed fields missing from the inventory.

### Prior §4. Statistics (ANALYZE)

Two-phase, cheap first:
1. **Metadata phase** (always, no data read): from Parquet footers + manifest
   stats — row counts, min/max/null-count/NDV-per-file aggregated per column, per
   partition. Populates `pg_statistic` slots for planner estimates.
2. **Sample phase** (when NDV from metadata is unreliable or user sets
  `lakehouse.analyze_sample_rows`): reservoir-sample rows during a parallel scan.

`autovacuum_analyze_scale_factor` applies as usual. Because Parquet stats are
always present, `ANALYZE` on Iceberg tables is nearly free vs heap.

### Prior §5. Table health surface

```sql
SELECT * FROM lakehouse.table_health('public.sessions');
-- avg_file_size_mb | small_files_pct | dv_rows_pending | eq_delete_files
-- snapshot_count | oldest_unexpired_snapshot | bytes_to_reclaim | last_maintenance
SELECT * FROM pg_lakehouse.maintenance_log WHERE relid = 'public.sessions'::regclass;
```

Alerting threshold guidance ships in docs: act when `small_files_pct > 30` or
`dv_rows_pending / reltuples > 0.1`.

## Superseded · 2026-12-30

Two booleans previously allowed sizing to mask observation. One mode
now makes that precedence explicit. Separate scalar shadow slots let
operators observe without enabling a plan change during collection.
