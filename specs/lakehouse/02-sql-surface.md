# 02 — SQL Surface, Configuration, Metadata

## 1. Catalog management

Iceberg catalogs are registered server-wide objects, stored in a new catalog
`pg_lakehouse_catalog` (name, type, options JSONB, credential *references* — never
secrets, see [09-security.md](09-security.md)).

```sql
-- REST (Polaris, Unity, Nessie-REST, S3 Tables, Glue-Lake-Formation-REST, custom)
SELECT lakehouse.create_catalog('prod', type => 'rest',
           endpoint    => 'https://rest.lakehouse.example.com/v1',
           warehouse   => 'anvai-warehouse',
           credential  => 'env:ICEBERG_PROD_TOKEN');   -- reference, resolved at use

-- AWS Glue (region-scoped)
SELECT lakehouse.create_catalog('aws', type => 'glue', region => 'us-east-2');

-- Hadoop/Hive metastore (read-only metadata support in v1)
SELECT lakehouse.create_catalog('hms', type => 'hadoop', uri => 'hdfs://nn:8020');

SELECT lakehouse.alter_catalog('prod', options => '{...}');
SELECT lakehouse.drop_catalog('prod', restrict => true);
SELECT * FROM lakehouse.catalogs;
```

Rules:
- Catalog names are unique per server. A table's catalog is fixed at creation.
- `type => 'rest'` profiles are auto-detected from `GET /v1/config` (server
  capabilities header) and validated against the REST spec conformance list.
- Specify a catalog explicitly. The proposed default catalog and SQL
  catalog DSN settings are unimplemented.

## 2. External tables (attach)

```sql
CREATE FOREIGN TABLE analytics.events ()
  SERVER prod
  OPTIONS (table 'warehouse.events',   -- fully-qualified Iceberg table name
           branch 'main',              -- optional: pin a ref
           'lakehouse.mvcc' 'statement');  -- visibility model, see doc 07

IMPORT FOREIGN SCHEMA warehouse
  FROM SERVER prod INTO analytics
  LIMIT TO (events, clicks);
```

Options (all optional):
| Option | Meaning | Default |
|---|---|---|
| `table` | fully-qualified Iceberg table name | required |
| `branch` / `tag` | pin reads/writes to a ref | catalog default ref |
| `snapshot_id` | pin reads to a snapshot (read-only) | latest |
| `format_version` | max accepted metadata version | v3 *(status: the writer emits v2 and v3 reads are gated loudly — doc 14 §3 slices V1–V3 lift this; the option is honored at `create_remote` in slice V3)* |
| `readonly` | forbid DML at FDW level | false *(superseded 2026-12-08, module 05b: writes are opt-in per table, so the default already is read-only and the option is not needed)* |
| `writable` | opt the table into direct appends (`INSERT`, `COPY FROM`; one append snapshot per transaction per table — [module 05b](modules/05b-fdw-direct-writes.md)) | false |
| `scan_tasks_per_worker` | parallel scan granularity | 8 |

`ALTER FOREIGN TABLE … OPTIONS (SET branch 'audit-2026')` re-pins without re-attach.

## 3. Managed tables

### Writer options on managed and foreign tables

The fork and the stock PostgreSQL 19 FDW accept the same four table options.
The managed syntax applies to the fork. These examples set the physical
layout only. A managed table still needs its attachment. A foreign table
still requires a separate `writable 'true'` opt-in, the checked role's
mapping and an eligible unpinned table. A read binding grants no writes.

```sql
CREATE TABLE public.sessions (id bigint, payload text)
USING lakehouse WITH (write_mode = staged, target_file_size = '128MB',
    parquet_compression = zstd, parquet_row_group_size = '32MB',
    parquet_row_group_rows = 262144);

ALTER TABLE public.sessions SET (target_file_size = '64MB');
ALTER TABLE public.sessions RESET (parquet_row_group_rows);
ALTER FOREIGN TABLE analytics.events OPTIONS (ADD target_file_size '64MB');
ALTER FOREIGN TABLE analytics.events OPTIONS (SET target_file_size '128MB');
ALTER FOREIGN TABLE analytics.events OPTIONS (DROP target_file_size);
```

| Table option and matching `lakehouse.` setting | Default | Range or choices |
|---|---|---|
| `target_file_size` | 128 MiB | 32 MiB through 4 GiB |
| `parquet_compression` | `zstd` | `zstd`, `snappy`, `uncompressed` |
| `parquet_row_group_size` | 32 MiB | 1 KiB through 128 MiB of uncompressed data |
| `parquet_row_group_rows` | 262144 | 1 through 1048576 rows |

Specify each option once. A table size without a unit denotes **bytes**.
Use PostgreSQL size units such as `kB`, `MB` or `GB` for clarity. Table
sizes start with a digit and use `pg_size_bytes` for conversion. Row counts
contain decimal digits only.
The size GUCs retain PostgreSQL's **kB** base unit. Both packages register
all four user-settable GUCs when the extension library loads. For example,
`SET LOCAL lakehouse.target_file_size = '64MB'` supplies a fallback within
the current transaction. `lakehouse.direct_stage_max_size` controls buffering
before a direct append starts streaming.

The writer resolves each field once at open. A table option wins over the
corresponding Iceberg property, which wins over the fallback. Row counts
are local. Direct FDW writes and managed copy-on-write take their fallback
from the session. Manual and background publication of staged rows use the
same fixed v1 defaults in the table above, regardless of either session's
settings. Change table options explicitly to affect the next publication.
Capture of staged rows requires no remote lookup. See the
[writer policy](modules/05d-parquet-emission.md#policy) for Iceberg property
names, group boundaries and file sizing.

Two more table options, without a session setting, ask for Bloom filters
(library 0.14 and the stock package):

```sql
ALTER TABLE public.sessions SET (parquet_bloom_columns = 'id, payload', parquet_bloom_fpp = 0.01);
ALTER FOREIGN TABLE analytics.events OPTIONS (ADD parquet_bloom_columns 'id, "Mixed Case"');
```

`parquet_bloom_columns` names `integer`, `bigint`, `text` or `varchar` columns.
`parquet_bloom_fpp` is the false-positive rate, 0.0001 through 0.1, by default
0.01. [Module 05e](modules/05e-parquet-auxiliary-data.md#options) has the rules,
and how they go with the Iceberg table's own properties.

A managed table can hold the six in its row of `lakehouse.managed_tables`
instead (extension 0.12, the last two 0.14), which needs no table option and so no core patch:

```sql
SELECT lakehouse.set_table_option('public.sessions', 'target_file_size', '64MB');
SELECT lakehouse.set_table_option('public.sessions', 'target_file_size', NULL);  -- reset
```

A value gets the check of the table option of its name. The table's option
wins over its row, and the row wins over the Iceberg property and the
fallback. The table's owner calls the function, on an attached table, with
the right to write `lakehouse.managed_tables`. A role with that right can
also write the row directly, past the function's checks. A value the writer
refuses then fails each copy-on-write `INSERT`, `UPDATE` and `DELETE` of that
table, its publication, `lakehouse.table_health` and a rewrite without an
explicit target, until it is reset; an `INSERT` into a staged table still
commits, and its rows wait unpublished. A dump with data carries the row's values since
extension 0.15 ([module 03](modules/03-managed-visibility.md#logical-dump-and-restore-2026-12-09-probed)).
*(Superseded 2026-12-27: it did not carry them.)*

The row holds the table's `write_mode` too (extension 0.13):
`SELECT lakehouse.set_table_option('public.sessions', 'write_mode', 'staged')`.
The table's option wins over it, and it wins over the session's
`lakehouse.write_mode`. The call locks the table against readers and writers
until its transaction ends, and while the table has rows not yet published it
takes `staged` only. A transaction that has already changed the table cannot
give it another mode. A table written in `cow` mode that is made staged shows
none of its rows in the lake until `SELECT lakehouse.adopt_base('t')` or the
next publish records its base
([spec 15 §3.7](15-staged-writes-and-caching.md#37-where-a-tables-write-mode-comes-from-2026-12-27)).

Only the relation owner or a role with equivalent authority can change
the table options. They belong to the table, so a server or a user mapping
cannot supply them. Schema dumps carry the explicit values, including
when the managed identity must be reattached after restore. They do not
write Iceberg table properties or include session fallbacks. The
[offline check](../../src/test/lakehouse/fixtures/writer-options-check.py)
verifies settings and read-only behavior after schema restore.

### Proposed managed syntax and historical implementation notes

The following example combines planned syntax and features. Use the
writer options above for the supported local form.

```sql
CREATE TABLE public.sessions (
    sid     bigint,
    uid     int NOT NULL,
    payload jsonb,
    at      timestamptz NOT NULL,
    country text
)
USING lakehouse FORMAT iceberg
PARTITION BY RANGE (at)            -- translated to Iceberg partition spec
WITH (catalog = 'prod', location = 's3://anvai-warehouse/public/sessions',
      format_version = 3, target_file_size = '128MB',
      parquet_compression = zstd, write_mode = copy_on_write);
```

- `USING lakehouse FORMAT iceberg` + `DEFAULT_TABLE_ACCESS_METHOD = lakehouse` makes it the
  default for a database (opt-in per-DB via ALTER DATABASE). The AM registers at
  extension install time via runtime `CREATE ACCESS METHOD` (an ordinary pg_am
  row) — no bootstrap-catalog edits. Slice-26 note: `FORMAT iceberg` and
  `PARTITION BY` parsing arrive with managed DDL (slice 27+); until then
  `USING lakehouse` alone is the working surface.
- Table identity (which remote Iceberg table this relation maps to) lives in
  `lakehouse.managed_tables` (relid PK + identity + endpoint + s3 + snapshot
  pin), attached per table; slice 27 wires the row automatically at CREATE
  time. DROP removes the row via the `lakehouse_drop_gc` event trigger (table
  AMs get no drop hook). Supported in the skeleton: scans (delegating to the
  FDW session pipeline — one scan engine, two attach surfaces) and
  `DEFAULT_TABLE_ACCESS_METHOD`. Cleanly rejected until their slices: INSERT
  (27), UPDATE/DELETE (28), MERGE (29), indexes / parallel scans /
  TOAST / CLUSTER / TABLESPACE moves (29+). `TRUNCATE` landed with the
  spec 22 follow-ups (transactional: overwrite snapshot for `cow`; for
  `staged` an MVCC DELETE of unpublished segments plus a deferred overwrite
  of the published base; `ON COMMIT DELETE ROWS` on a same-transaction table
  stays `0A000`). *(Amended 2026-12-08: parallel scans landed with spec 22
  follow-up Slice 2 (#172), single-row `INSERT` with M2 slice 27 and
  `COPY FROM` with Phase 2 Slice 3, and `MERGE` decomposes through the
  slice 28/29 DML contract ([07-transactions.md](07-transactions.md)); still
  refused are indexes, TOAST, CLUSTER, TABLESPACE moves and any rebuild. Column DDL follows the fixed-layout rules of #199 (module 03,
  "Column layout of staged rows"): `ADD COLUMN` and `RENAME COLUMN` are
  refused once a table has an identity or rows, so the `ADD COLUMN` line of
  the example below applies to a table that has neither.)*
- Iceberg partition spec derived from `PARTITION BY`; supported partition
  transforms v1: identity, year, month, day, hour, bucket[N], truncate[W].
  Syntax: `PARTITION BY RANGE (month(at)), HASH (bucket(16, uid))` — parsed by the
  AM's DDL hook, not by core grammar (core only validates identifier lists).
- Unsupported columns/types are rejected at CREATE time with a clear error and a
  suggested mapping ([05-types.md](05-types.md)).

```sql
ALTER TABLE public.sessions SET (target_file_size = '64MB');
ALTER TABLE public.sessions ADD COLUMN ip inet;          -- schema evolution
ALTER TABLE public.sessions SET PARTITION BY ...         -- spec evolution (new specs, v2 style)
SELECT lakehouse.write_to_branch('public.sessions', 'etl-2026-11-19', from => 'main');
```

*(Amended 2026-12-07 — the column rules a managed table enforces today, module 03
"Column layout of staged rows".) A managed table's column layout is fixed
once it has an identity or staged rows: `ADD COLUMN` and `RENAME COLUMN`
are refused (`0A000`); `DROP COLUMN` is refused while the table has
unpublished staged rows (publish first: `lakehouse.publish_staged`), and
changes this table only, so `UPDATE`, `DELETE` and `MERGE` are refused
until the lake table drops the column too; a
rebuild — any `ALTER TABLE` action core rebuilds the table for — and
`SET ACCESS METHOD` are refused as `CLUSTER` is, since managed rows do not
live in a heap to be swapped. `ALTER COLUMN ... SET DEFAULT` and
`DROP COLUMN IF EXISTS` on a missing column are ordinary catalog behavior,
and a table without an identity may still add, drop and rename columns.

A managed row has no lasting `ctid`: another change to the table can give it
to another row, and rows not yet published share one placeholder. A query may
use `ctid` in a condition, at the cost of a full scan. An `UPDATE`, `DELETE`
or `MERGE` that uses the `ctid` of its target is refused (`0A000`), also
through a parent of the table; select the rows by a key. `RETURNING ctid` is
allowed, and shows a placeholder for a new row. The `ctid`
cast to text is not refused, and is right only while the table has not changed.
`WHERE CURRENT OF` is refused too. Declare a cursor
with `SCROLL` to move it backwards over a managed table (follow-up 13). [Rules](22-managed-vs-fdw-shapes.md#follow-up-slices-2026-12-04), follow-up 10.

A managed table takes no `AFTER ... FOR EACH ROW` trigger and no foreign
key but a `NOT ENFORCED` one (`0A000`), also through a partitioned parent. Use an
`AFTER ... FOR EACH STATEMENT` trigger, which gets the changed rows with
`REFERENCING OLD TABLE` and `NEW TABLE`. [Rules](22-managed-vs-fdw-shapes.md#follow-up-slices-2026-12-04), follow-up 11.

For DROP and TRUNCATE see the [current lifecycle rules](22-managed-vs-fdw-shapes.md).
The earlier `lakehouse.drop_purge` proposal is unimplemented. Do not rely
on a SET to delete or retain remote data.

## 4. Time travel & refs (both table kinds)

```sql
SELECT id FROM analytics.events
  WHERE id < 100
  FOR TIMESTAMP AS OF '2026-11-01 00:00+00';
SELECT id FROM analytics.events FOR VERSION AS OF 8995342215659429317;
SELECT id FROM analytics.events FOR TAG AS OF 'weekly-2026-45';
SELECT lakehouse.rollback('analytics.events', to_snapshot => 8995342215659429317);
```

*(Amended 2026-11-19, slice 19 — implementation replaces the original
"parser hook + ParseNamespaceItem field" sketch below.)*

**Implemented surface (slice 19).** The `FOR … AS OF` clause parses in the
**locking-clause position** (same slot as `FOR UPDATE`: after WHERE/ORDER BY,
before LIMIT). It cannot attach to a single table_ref: after a from-item a
bare `FOR` already starts the row-locking clause, and LALR(1) cannot
distinguish the two — so the pin is a query-level clause instead.

Semantics:

- The pin applies to **every lakehouse foreign table of that SELECT**
  (plain tables are simply unpinned; other FDWs ignore it). One pin per
  SELECT — it rides in `SelectStmt.lockingClause` as a raw `DefElem`, and
  consumers of that list skip `DefElem` entries.
- Per-table pinning stays available via the `snapshot_id` foreign-table
  option (slice 18); a query-level `FOR … AS OF` wins over it.
- `FOR TIMESTAMP AS OF` accepts one constant timestamp string (resolved at
  parse-analysis time via `timestamptz_in` into epoch milliseconds, so a
  stored view's meaning does not drift with the session timezone); it
  selects the **latest snapshot at or before** that timestamp.
- `FOR VERSION AS OF` accepts an integer snapshot id (int64; ids beyond
  int32 lex as float literals and are validated at parse time).
- `FOR TAG AS OF` accepts a quoted ref name — tags and branches both name a
  snapshot (the metadata `refs` map is the source of truth).
- A selector matching no snapshot (unknown id/ref, timestamp before the
  first snapshot) fails at plan time with `object not found`; invalid
  literals fail at parse-analysis time.
- The pin survives rule storage (views/rules keep it verbatim — the RTE
  carries the canonical selector string `ts:<ms>` / `id:<n>` / `ref:<name>`).
- Not applicable to bare `VALUES` or to set operations (the grammar only
  accepts it in the plain-select position).

Implemented in the `[core-allowlist]` patch: `gram.y` (one alternative in
`for_locking_clause`, ~12 lines), `kwlist.h` (`TAG` unreserved keyword),
`parse_clause.c` (selector resolution + `applyLakehouseTimeTravel`),
`parse_relation.c` (DefElem skip in `isLockedRefname`), `analyze.c`
(DefElem skips + apply call), RTE field `lakehouse_snapshot`
(`parsenodes.h` + `outfuncs/readfuncs`), catversion bump.

*(Original design — superseded:)* planner-level hook producing a
snapshot-pinned scan descriptor; works identically for managed and external
tables. `FOR …` clause was sketched as ~15 lines of grammar plus a
`ParseNamespaceItem` field. The TableAM (managed tables) path will consume
the same RTE field once M2 lands; external-table semantics above are final.

## Pinned integer distinct counts

Version 1.47 and stock 1.5-fdw add
`lakehouse.refresh_distinct(target regclass, key_columns text[], max_file_mib integer)` (2026-12-24: raises `0A000` on the PostgreSQL 17 stock package, [module 06n](modules/06n-pg-compat.md)).
The strict, volatile, parallel-unsafe function runs with the caller's
rights. PUBLIC has no EXECUTE privilege. It returns one row per key in
input order with `column_name text`, `snapshot_id bigint`, `files_read bigint`,
`live_rows bigint`, `nonnull_rows bigint`, `distinct_estimate bigint` and
`exact boolean`. The size argument limits the sum of active data file
lengths, in MiB. See [owner workflow and limits](08-maintenance.md#41-refresh-clustered-integer-keys).

## Tracked cache memory (2026-12-15)

Extension 1.48 (fork only) adds the diagnostic
`lakehouse.cache_memory_stats() RETURNS jsonb`. EXECUTE is revoked from
PUBLIC when the script runs, as for the owner figures of
`cache_delivery_stats(true)`: a role needs an explicit grant. The document
reports the calling backend's tracked cache memory: `block_cache`,
`metadata_store` and `private_ranges`, each with `charged` (bytes) and
`entries` now and the cumulative `copied_bytes` (private copies made for a
caller), `served_bytes` (handed out of a shared buffer before any copy) and
`served_disk_bytes` (the same from the cold tier), `evicted_bytes`,
`released_bytes`, `rejected_bytes`, `pending_bytes` and `held_bytes`
([21a](modules/21a-instance-ranges.md#memory-budget--2026-12-15) defines
each); and `private_spool`, whose `budget` is the backend's
live `range_cache_disk_kb` limit converted to bytes and whose `charged`
is what the spool holds.
The [Parquet diagnostics](modules/21b-parquet-metadata.md#evidence-and-rollout)
add `parquet_metadata` for profiled work and `parquet_retention` for
descriptor memory. The latter reports `entries` and byte counts
`charged`, `resident` and `pinned`. The descriptor and raw block charges
share one capacity. Pinned descriptors may also be resident.
The counters belong to the backend that answers. A connection that has not
scanned reads zero charged and zero counters in every cache (the spool budget
is a setting, so it reads its value). `owner` carries the owner's own
document (resident and cold-tier bytes, served by tier, retired, pending) as
read through its status operation — the same for every caller — and is null
when no owner is published or it does not answer. Diagnostics only, never a
policy input; the memory budget contract is in
[21a](modules/21a-instance-ranges.md#memory-budget--2026-12-15).

## Parquet range delivery (2026-12-13)

Extension 1.46 and stock 1.4-fdw add the operator diagnostic
`lakehouse.cache_delivery_stats(server_wide boolean DEFAULT false) RETURNS jsonb`.
Grant EXECUTE explicitly. The default returns the current backend's lifetime
totals. True reads the shared totals since statistics segment initialization,
including workers that have flushed at scan boundaries. Subtract snapshots
on an isolated server after the workers finish. Concurrent activity and late
flushes can enter that window. Restart after a binary upgrade to avoid mixing
backends on different shared statistics versions, then update the extension.

The object has `version = 1`, `handle_hits`, `handle_bytes`, `memory_hits`,
`memory_bytes`, `disk_hits`, `disk_bytes`, `validation_probes` and
`validated_objects`. Counters are monotonic within their lifetime. The fork
also exposes backend deltas under `lakehouse.request_stats()->'delivery_v1'`.
Only that view follows `request_stats_reset()`. The existing `cache_stats()`
and `origin_stats()` composites retain their columns and reset semantics.
See [delivery accounting](23-reader-reuse.md#range-delivery-accounting-2026-12-13).

## Reader execution telemetry

**Both collectors default to off on the fork.** See the
[opt-in examples and operating limits](../../scripts/perf/capture-policy.md).
An authorized session can enable query events with `SET lakehouse.telemetry = on`.
Since extension 1.28 these events include foreign and managed reader details
in the private `lakehouse.query_stats` table. The independent
`lakehouse.scan_stats_sample_rate` controls `table_stats` and `column_stats`.
Set it to 1 for every eligible scan or a fraction for sampling. Both
collectors can add commit latency and WAL to SELECT statements.
Training queries can project six stored scalar features directly. Use the
versioned `reader_event jsonb` for per-scan geometry and policy details.
Administrators can enable `lakehouse.telemetry_plan_rows` (default off) to
include actual rows, loops and planner estimates for serial joins and foreign
scans. [Row and loop diagnostics](19-query-shape-taxonomy-and-cost-model.md#join-and-scan-row-estimate-diagnostics)
A tenant Iceberg archive can persist the same typed features and a UTF-8
JSON event. The server automatically applies
`lakehouse.join_key_pruning` (`PGC_SUSET`, default on) on eligible serial
and parallel inner/semi hash joins over `int2`/`int4`/`int8`/`date` keys
(scoped and unscoped published scans, up to eight AND-composed bounds per
probe scan). A completed serial integer build can exclude gaps when it has
at most 256 non-NULL observations, counting duplicates, and every projected
probe column has a proven lossless conversion. Eligible FDW and plain
managed probes retain up to 16 KiB of key values each. Static integer
lists remain capped at 64 entries. Capture-bound cuts, staged and
row-secured scans decline runtime join filtering. Larger builds,
dates and parallel hash retain their existing range policy.
[Selection and limits](modules/02d-embedded-published-reader.md#choosing-a-set-or-a-range-at-build-completion)

`lakehouse.nestloop_guard` (`PGC_USERSET`, default `on`; 2026-12-24: not defined on the PostgreSQL 17 and 18 stock packages, [module 06n](modules/06n-pg-compat.md)) uses core's
`join_path_setup_hook` to inspect bare lakehouse scans, `RTE_SUBQUERY`
subroots, and flattened `UNION ALL` append parents (their members are reached
through the current root's append child links; `RTE_CTE` is left to
`cte_stats_hook` since `CteScan` already materializes). Base-relation
summaries are indexed directly by range table position once per planner root
(and a root without a lakehouse relation returns immediately), while
transient join-relation views are derived from their current members on each
call so GEQO trials never see stale joinrel state. Expressions are walked
only once a lakehouse input is in the join: a volatile function or explicit
locking row mark (`FOR [KEY] UPDATE/SHARE`) in either side's subqueries,
append members, `TABLESAMPLE` clauses, values/function/CTE RTEs, retained
restrictions, internal join clauses, referenced `SubPlan` / `PARAM_EXEC`
`InitPlan` producers, or the join's own clauses declines the guard.
Single-key and partially-supplied multi-key parameterized index lookups on
non-lakehouse inner tables are preserved; for a mixed lakehouse+local joinrel
on the inner side, a parameterized `NestPath` is preserved only when a
semantically proven `<= 1`-row base outer input (one-row `VALUES` without
SRFs, `RESULT`, `LIMIT_OPTION_COUNT` `<= 1` subquery, ungrouped SRF-free
scalar aggregate subquery, or immediate non-partial `UNIQUE`/`PRIMARY KEY`
equality whose operands share one type and whose index and query collations
agree on equality) joins a `NestPath` whose non-lakehouse inner child depends
jointly on parameters from both `outerrel` and the sibling inside `innerrel`
(e.g. a two-key index lookup or a single index key parameterized by both
inputs). Cross-type equalities and collation-insensitive predicates on a
collation-sensitive unique key are not proofs. Unbounded tables with low
`reltuples` are not exempted based on
statistics alone, preventing stale stats or multi-row outers from rescanning
a sibling remote scan. It clears `PGS_NESTLOOP_PLAIN` on unmaterialized lakehouse inner
inputs whenever `Hash Join` or `Materialize` is available, and clears
`PGS_NESTLOOP_ANY` on both orientations of hashable equijoins involving a
lakehouse relation when `Hash Join` is available and either side has
estimated `rows > 100`, or a lakehouse relation behind a subquery or append
member on either side has more than 100 rows (a bare input keeps the
threshold on its estimated rows). This prevents remote Parquet rescan storms,
repeated inner `GroupAggregate` loops (the `q15`/`q82`/`q68` shapes), and
quadratic `Materialize` loops when correlated multi-key joins underestimate
one side.

**`lakehouse.group_estimates`** (2026-12-24: not on the PostgreSQL 17 stock package, [module 06n](modules/06n-pg-compat.md)) (`PGC_USERSET`, default `off` on both
hosts) enables collection on explicit two-column distinct refreshes
and use in new plans for grouped distinct counts. Column order matters.
See [setup, scope and caveats](08-maintenance.md#42-estimate-groups-with-multiple-values).

**`lakehouse.grouped_membership`** (2026-12-24: not on the PostgreSQL 17 stock package, [module 06n](modules/06n-pg-compat.md)) (`PGC_USERSET`, default `auto` on both
hosts) controls a cost-based rewrite of a repeated self-join CTE used
only in positive integer key membership tests on eligible lakehouse tables,
[foreign and managed](19-query-shape-taxonomy-and-cost-model.md#managed-membership). On stock PG19, have an administrator
[preload the module or run `LOAD 'anvai_lake_fdw'` in the session](../../src/backend/access/lakehouse/stock/README.md#opt-in-cte-pivot)
before planning. Setting the variable alone cannot install the hook.
Use `SET LOCAL lakehouse.grouped_membership = off` before planning
to compare the original pair join. An ordinary foreign table can use
the current catalog head or a positive table snapshot pin. A bound
server still requires a pin. Automatic selection estimates the cost of emitting pairs
versus grouping once. It needs table SELECT and usable row and distinct
counts from the configured statistics source. `force` skips the cost
comparison for controlled experiments. All semantic and execution
privilege checks still apply. Use `EXPLAIN (VERBOSE)` to inspect the
CTE producer and `SET LOCAL client_min_messages = debug1` to see costs.
Skew or stale statistics can make grouping slower. Replan prepared
queries with `DISCARD PLANS` after changing the setting. See
[spec 19, entry 4](19-query-shape-taxonomy-and-cost-model.md#entry-4-positive-membership-in-a-self-join).

`lakehouse.cte_predicate_pushdown` (2026-12-24: not on the PostgreSQL 17 stock package, [module 06n](modules/06n-pg-compat.md)) (`PGC_USERSET`, default `on` on the fork,
`off` on stock PG19) wraps a multiply-referenced, non-recursive, volatile-free
CTE (`CTEMaterializeDefault`, all references direct in a volatile-free outer
`FROM`) with
the per-column disjunction of strict built-in single-column top-level `WHERE`
predicates shared across every reference (`P_1 OR ... OR P_k`; equalities on one
column fold to `= ANY`), delegating
pushdown legality through subqueries, `GROUP BY`, `UNION ALL`, `WINDOW`, and
`LIMIT` to PostgreSQL's own `pull_up_subqueries` and `qual_is_pushdown_safe`,
subject to a separate equality check for every proposed output column
and every set-operation arm. The predicate must preserve each grouping,
partition and `DISTINCT ON` class it can reach. A directly traced key
must agree on equality with the predicate under its collation. Derived
outputs such as `scale(numeric)` and `octet_length(bpchar)` can separate
equal keys and are ineligible.

**Filter placement (2026-12-14).** A producer with a non-heap table access
method keeps the shared filter above its original result. When the
producer has no limit or offset, a separate projection with a zero offset
provides the planner boundary. The original producer keeps its native
plans, such as manifest-backed `COUNT(*)`. The filter reduces rows
delivered to the shared CTE without advancing SQL datum conversion. A
valid Iceberg decimal can overflow a narrower PostgreSQL type. Checking
the handler alone cannot prove that all projected values convert
successfully. Heap-only producers retain eligible storage-side predicate
pushdown, including the q42/q43 SQL fixture.

**Conversion-exact lakehouse scans (2026-12-14).** Under `dynamic`
statistics the planning cycle reads each lakehouse foreign table's schema
while sizing its scan. A producer over a single base relation may use that
schema to prove conversion exactness. The base scan must have no producer
quals, security quals, table CHECK constraints, or partition constraints.
A producer with joins, set operations, grouping, windows, `DISTINCT`, or
an `EXISTS` subquery keeps the fence, including the lakehouse q42/q43
producers. The base filter is one integer equality or membership in a
nonempty list of non-null constants of the same type. The planner must
retain the scan so it can recheck the proof after schema evolution. For
example, combining `id = 1` with a producer's `id = 3` can remove the
scan before execution. The rewrite asks for a schema proof after these
eligibility checks, so a fenced input that core planning discards makes no
extra catalog request. An owner-privilege view whose scan is checked as
another user keeps the fence, matching the ordinary planner's restriction
on dynamic statistics. When every attribute in an eligible producer has a
PostgreSQL type that receives every value of its Iceberg field, a pushed
restriction prunes nothing that could have failed to convert, so the
shared filter may advance to the base scan. The proof is per referenced
attribute: `int` to `integer` or `bigint`, `long` to `bigint`, `float` to
`real` or `double precision`, `double` to `double precision`, `time`,
`boolean`, and `decimal(p,s)` to an
unconstrained `numeric` or a declared `numeric(p',s')` whose scale is the
field's own (`s' = s`) with precision at least `p`. A declared numeric
rescales to its own scale before it checks the precision, so a larger
declared scale is not a proof: `decimal(7,2)` `-99999.99` overflows
`numeric(7,4)`. A narrower declaration, another scale, a `date` or
timestamp (the Iceberg ranges exceed PostgreSQL's), a string (Iceberg can
store NUL and PostgreSQL rejects it), a field outside the type matrix, a
whole-row reference, a table
with inheritance children, and a cycle without the schema (`recorded`)
keep the filter above the producer. So do two fields with exactly the name
of one attribute, which prevents an unambiguous proof, and
an attribute whose name holds the proof's separators (`;` or `:`). Names
are matched exactly, as the scan resolves them: a field `ID` beside `id`
is another field, and the proof and the scan's re-check agree on it. The
pinned source and projection must still hold for shared row-group pruning.

The shared restriction is marked when it is written, and the planner
copies the mark along, so a scan can still tell it from the producer's own
restrictions once both have reached the same relation. The proof travels
with the plan as the fields it was made on (`fdw_private`, keyed by the
relation and snapshot selector). Execution checks the observed schema
before planning the scan. A failed proof leaves the producer's own
predicate in effect without resolving the catalog or snapshot again.
`EXPLAIN ANALYZE` reports the fallback as `Lakehouse exact-scan schema
changed`. Parallel workers import the leader's plan.

The producer's own predicate controls file pruning. A valid proof also
allows the shared restriction to prune row groups after the reader opens
each retained file and validates its projection. Shared pruning requires
Parquet field IDs and projected Arrow types compatible with the proven
logical schema. Files that contain legacy name-mapped columns or evolved
physical types keep the producer's original row groups. PostgreSQL evaluates
the shared restriction on rows in retained groups. A time column must retain
all six fractional digits to qualify for this proof.

**Producer boundaries (2026-12-14).** A query reading a subquery may
forward its columns through one ungrouped, single-source wrapper at a
time. The wrapper's filter must also avoid merge-joinable equalities and
their negations between two column expressions. Such a comparison can imply a restriction on an output
whose equality was never checked. Grouping again can obscure the original
expression. An explicit or
implicit join can infer a restriction on another input. Both shapes keep
the original plan when they read a subquery. Joins of base tables inside
the grouped source remain eligible, as in q42/q43.

The producer admits only `UNION ALL` at every set-operation node.
An inner `INTERSECT`, for example, can compare values under a different
collation from the outer append. A producer containing `EXISTS` stays
eligible only if the entire producer is free of grouping, aggregates,
windows, `DISTINCT` and set operations. Pulling a subquery up into a
semi-join can carry a filter into a different query level. These limits
apply per candidate CTE, independently of its consumers.

An aggregate output cannot supply a pushed predicate at a level that
also has windows or `DISTINCT`, since a `HAVING` filter can run first.
A window output is likewise ineligible
before `DISTINCT`. Other proven columns can still supply a filter.

A CTE whose body or containing consumer query (including sibling and nested
`WITH` CTE definitions, declining recursive sibling CTEs) contains any
expression outside a strict positive non-throwing allowlist (total scalar
B-tree comparisons with resolved collations, validated constant-pattern `LIKE`
and deterministic-collation `ILIKE`, `GREATEST` and `LEAST` with
a built-in default B-tree family and comparator, total non-throwing widening casts — note
PostgreSQL integer-to-float widenings are total and round identically on both
arms — non-throwing text/numeric helpers, bounded `numeric(p,s)`
arithmetic/rounding (`ceil`/`floor`) or bounded-operand zero-guarded
`CASE x WHEN 0 ... ELSE a / x END` division, non-overflowing constant `int4`
addition/subtraction and `numeric::text` formatting in consumer queries, 1-D
scalar `ArrayExpr`, `EXISTS` sublinks, safe scalar
sort/group/distinct/window/setop keys with resolved collations and standard
`pg_catalog` B-tree operators (including `INTERSECT ALL` and `EXCEPT ALL`),
total non-throwing set-operation branch coercions, and safe
integer/bounded-numeric aggregates and unqualified window functions — without
explicit `IGNORE NULLS`/`RESPECT NULLS`, and `sum(int4)` accumulates in `int8`,
overflowing only beyond ~4.3×10⁹ near-`INT4_MAX` rows in one group — while excluding inherited/partitioned scans (`ONLY`
stays eligible), volatile or throwing consumers, calls omitting defaulted
arguments, domain `CHECK` coercions, polymorphic dynamic-cast functions
(`to_json`, `JSON_ARRAY`), custom sort/equality operators (`ORDER BY ... USING`),
nested row locks, scalar sublinks, data-dependent `LIKE` patterns,
nondeterministic-collation `ILIKE`, unresolved collations, composite
sort/group/distinct/setop keys, non-total set-operation coercions (such as
`date` to `timestamp`), unbounded numeric quotients or rounding, `bit_length`,
multidimensional array construction, fixed-width integer/float overflow,
unguarded division, domain-restricted math/string functions,
narrowing/domain/I-O casts, `TABLESAMPLE`, SRFs, negative `LIMIT`/frame
offsets, and virtual generated columns) keeps its ordinary plan. On stock
PG19, enabling the GUC also requires the candidate CTE to contain at
least one lakehouse foreign table. Both builds decline every other foreign
data wrapper across producer and consumer subqueries, including `EXISTS`
and sibling CTEs. A different wrapper can evaluate remote expressions whose
errors are absent from the local query tree.
[Field definitions, units, scope and archive requirements](19-query-shape-taxonomy-and-cost-model.md#reader-event-and-training-columns)

## 5. GUCs

**[Every setting, with its default, limits and who may set it](modules/02i-settings-reference.md)**
· **[Which settings work together](modules/02j-settings-guide.md)**

**[TPC-DS SF100 configuration and verification](../../scripts/perf/sf100.md)**
(2026-12-15). Both `reuse_metadata` and `manifest_validation_concurrency`
are user-settable. A role or database default can select the workload
profile at login. An explicit session or transaction can override it.
Record both effective values and their sources for each execution arm
of the re-baseline sweep. An absent setting means the build did not
report it. Never infer a width from the scale factor or the arm name.

### Automatic read policy · 2026-12-13

The experimental [Parquet metadata cache](modules/21b-parquet-metadata.md#evidence-and-rollout)
is off by default. Only administrators or roles granted SET can enable
`lakehouse.parquet_metadata_cache`. It does not change any validation TTL.

Both PostgreSQL packages install the following settings. These are
per-backend limits. Multiply by concurrent backends for capacity planning.
Disk space is claimed only as data is evicted from RAM.

| Setting in lakehouse | Default | Effect |
|---|---|---|
| rowgroup_pruning | on | Use sound static bounds, enable eligible runtime filters and admit [certified managed projection paths](modules/03-managed-visibility.md#column-projection-on-a-certified-cut) when planning |
| join_key_pruning | on | Completed-build bounds for eligible inner and semi hash joins |
| cache_max_bytes_kb | 256 MiB | Handle-scoped block LRU, 0 to 4194304 kB. Zero evicts blocks and bypasses validated data ranges and automatic metadata reuse. [Upgrade instructions](modules/02j-settings-guide.md#block-cache-upgrade) |
| catalog_config_ttl_sec | 600 s | Maximum REST config age, 0 to 600 seconds. Zero bypasses retention. SET LOCAL and RESET clear retained answers when the value changes. [spec 23](23-reader-reuse.md#rest-configuration-lifetime-2026-12-20) |
| catalog_concurrency | 8 | Table lookups one statement has in flight at once, 1 to 32. When a query level over two or more lakehouse tables is planned under `dynamic`, the lookups its statistics walks would make are sent together; each walk takes its table's answer, a refusal included. The requests are the walks' own. When the plan then runs, the checks of its tables' stored manifest lists are sent together too ([spec 23](23-reader-reuse.md#the-manifest-lists-of-one-statement--2026-12-25)). 1 sends them one after another. [spec 23](23-reader-reuse.md#concurrent-table-lookups--2026-12-22) |
| catalog_table_ttl_sec | 300 s | How long a backend uses a table's catalog answer across statements, 0 to 600 s. Within it a statement asks the catalog nothing for that table. Any commit or table creation this instance sends to a catalog ends every kept answer at once; another engine's commit is unseen by a read for up to this long; every statement but a plain `SELECT` asks, and so do every read of a transaction after it wrote a managed table and `SELECT count(*)` alone on a managed table. Kept only while the statement shares (`reuse_scope`) and the catalog configuration is kept (`catalog_config_ttl_sec`), for the shorter age. A commit of unknown outcome holds every answer off for 600 s, or until the server restarts. Never kept: a catalog that vends storage credentials. 0 asks on every statement. Not on PostgreSQL 17 and 18, where nothing is kept ([module 06n](modules/06n-pg-compat.md)). [spec 23](23-reader-reuse.md#table-answers-across-statements--2026-12-22) |
| range_cache_memory_kb | 64 MiB | Private validated Parquet ranges. Zero purges private memory and spill and bypasses shared ranges for this backend. |
| range_validation_prefix | off | Administrator (SUSET) option to validate retained eligible S3 data objects larger than 2,048 bytes with a 2 KiB prefix. Objects up to 2,048 bytes keep one byte. Metadata has a separate policy |
| range_cache_disk_kb | 4 GiB | Maximum Linux backend-private spill, zero closes the file |
| manifest_validation_concurrency | 1 | Per-open conditional manifest checks (1–8) for interruptible unbound S3 scans with statement sharing, positive block capacity and auto_prefix. See [spec 23](23-reader-reuse.md#bounded-manifest-validation) |
| reuse_metadata | auto | Check one byte, length and strong tag on eligible S3 reads. [auto_prefix](23-reader-reuse.md#metadata-proof) requests up to 2 KiB with If-Match. Also accepts validate and off |
| reuse_max_bytes | 64 MiB | Metadata objects per backend |

`SET LOCAL lakehouse.join_key_pruning = off` disables runtime filters.
`SET LOCAL lakehouse.reuse_metadata = off` disables metadata validation.
For a control without validated ranges set `range_cache_memory_kb = 0`.
Resetting the limit restores private capacity. The private cache starts
cold, while eligible reads can still find warm ranges on the shared owner.
[Authorization and eligibility](23-reader-reuse.md#automatic-policy-2026-12-13)
and [local controls](modules/fixtures/automatic-reader-20261213.jsonl)
describe which accesses can hit. The host must protect the OS temporary
volume as table data. Use zero disk capacity where local spill is forbidden.


The [writer settings](#writer-options-on-managed-and-foreign-tables) apply on both packages. Use the reference above to check scope. Some settings need a server
restart or configuration reload. Internal values are read-only. Storage
credentials never belong in settings ([security](09-security.md)).

| Reader performance setting | Defaults and scope |
|---|---|
| `lakehouse.agg_pullup` | On in the fork and in the stock PG19 package (stock default since 2026-12-17). Off restores the per-row SubPlan for A/B receipts. The aggregate pullup rewrites only this extension's foreign tables and, in the fork, its managed tables, and declines scans that may expand to inheritance children (a CTE body qualifies when it reads at least one of those tables and no other handler's foreign table, inheritance or partition parent, reference to another CTE, or function in FROM; local tables may join it); the same switch gates the count-existence rule, which in the fork also accepts managed tables. The extension library must be loaded before planning. The planner applies only validated shapes. [Rewrite registry](19-query-shape-taxonomy-and-cost-model.md#joined-input-extension-to-entry-1) |
| `lakehouse.parallel_small_ranges` | Off in both builds. The FDW samples the setting at scan open. It selects bounded range overlap inside the shared Rust reader. [Range delivery](modules/02c-parquet-range-delivery.md#bounded-range-overlap) |

### Validation max age

`lakehouse.metadata_validation_ttl_sec` is a user-settable duration from 0 through 600 seconds.
The shared reader supplies the 300-second default. For example,
`SET LOCAL lakehouse.metadata_validation_ttl_sec = '60s'` scopes a preference to
a transaction and `RESET` restores the inherited value. Zero requests fresh
validation. On PostgreSQL 19 and in the fork, a plain `SELECT` within the age
reads stored manifests, and a `metadata.json` with a UUID in its name,
without asking the object store, for at most ten minutes. A commit this
instance sends ends that at once, and so do a failure and the other events
the rule below lists. The manifest
list is always checked with the provider, and so are the data files at the
default of the [next setting](#data-validation-max-age). An expired
snapshot or a storage grant revoked for the list is therefore seen by the next statement
that reads a table with a snapshot ([rule](23-reader-reuse.md#checks-that-count-for-a-while--2026-12-24)).
The age also chooses the configured window of the validation-age study. With the study enabled, changing the age starts a
new study. [Lease admission and host overrides](23-reader-reuse.md#host-validation-max-age).

### Data validation max age

`lakehouse.parquet_validation_ttl_sec` (seconds, 0 to 600, default 0, superuser)
does the same for the data files, whose checks are always sent at the default.
On PostgreSQL 19 and in the fork, a plain `SELECT` within the age reads cached
ranges of a data file that any process of the server checked, without asking
the object store. It pays where queries repeat over many files.

An operator who sets it accepts this: for at most the age, a statement may
answer from cached ranges of a data file that was deleted, or that its storage
credentials may no longer read. A revoked grant that covers the table's
manifest list is still refused in the next statement. For one role:
`ALTER ROLE reports SET lakehouse.parquet_validation_ttl_sec = '5min'`
([rule](23-reader-reuse.md#checks-of-data-files-that-count-for-a-while--2026-12-27)).

## 6. Metadata views (`pg_lakehouse` schema)

| View | Source | Notes |
|---|---|---|
| `pg_lakehouse.catalogs` | `pg_lakehouse_catalog` + live probe cache | includes `server_capabilities` |
| `pg_lakehouse.tables` | join of pg_class + catalog metadata | `kind`, `format_version`, `location` |
| `pg_lakehouse.snapshots` | catalog metadata per table | `committed_at`, `operation`, `summary` |
| `pg_lakehouse.refs` | branches + tags | `is_branch`, `snapshot_id`, retention |
| `pg_lakehouse.files` | manifests (lazily loaded, cost-gated) | per-file: path, size, record count, NDV stats |
| `pg_lakehouse.partitions` | partition stats | files per partition, bytes |
| `pg_lakehouse.delete_files` | manifests | `eq_delete` / `pos_delete` / `dv` counts |
| `pg_lakehouse.maintenance_log` | local | per-table runs of rewrite/expire/orphan |

All views are permission-filtered to tables the user can `SELECT`.

## Superseded

**2026-12-30.** The private Parquet limits were
`lakehouse.cross_execution_cache` and `lakehouse.disk_cache_max_bytes`.
The first sounded like a switch and the second implied bare bytes.
The shared limits `lakehouse.instance_cache_memory` and
`lakehouse.memory_total` omitted the unit. All four already accepted
bare kB. The [new names](modules/02j-settings-guide.md#range-and-memory-upgrade)
make that unit explicit and distinguish private range storage from
instance storage and tracked memory. Defaults, limits and setting
contexts stay the same. [Explicit grants](modules/02j-settings-guide.md#parameter-grants-on-upgrade)
remain attached to the old names.

**2026-12-17.** `lakehouse.agg_pullup` was off by default in the stock PG19
package. It is now on, as in the fork, because PostgreSQL has no
decorrelated plan for a correlated aggregate on stock either
([spec 19 §2](19-query-shape-taxonomy-and-cost-model.md#why-object-storage-needs-the-rewrite)).

**2026-12-14.** Handler identity established which FDW the planner was
using. It did not establish whether a projected value could overflow its
SQL column. A two-row-group fixture reproduced SQLSTATE 22003 disappearing
when a filter removed the overflowing group. The filter placement above
keeps conversion before the shared restriction. Fencing every lakehouse
producer was later narrowed to producers with multiple inputs and scans
whose referenced columns are not proven conversion-exact (see *Conversion-exact lakehouse scans*); the
narrower rule keeps the same fixture's `22003`.

**2026-12-14.** The initial CTE rule accepted a direct `Var` traced
through subqueries or a post-aggregate/post-window output. It missed
grouping aliases and restrictions inferred through join equalities.
A post-aggregate predicate may also split a later window partition or
change which row survives `DISTINCT ON`. Checks of only the output
branches also missed equality inside set operations and joins inferred
from `EXISTS`. The producer boundaries above restrict those paths until
their equality semantics can be proved.

**2026-12-13.** The earlier §3 examples combined proposed partition,
format and write-mode syntax with the file target and Parquet codec. Their
original wording is retained above. The writer controls now have their
own grammar and precedence on both SQL surfaces. Staged publication uses
a fixed v1 fallback because the publishing backend can differ from the one
that collected the rows.

## Server-managed Parquet ranges · 2026-12-13

[21a](modules/21a-instance-ranges.md) revises the automatic read policy
for eligible Linux installations. A server with available worker capacity
starts one cache owner on demand. Preload the module and restart to
change the resident budget; the directories apply on reload. A module
loaded later has read-only instance and tracked memory limits.
Each `_kb` setting accepts bare kilobytes or an explicit size such as
`'64MB'`. See the [range and memory upgrade](modules/02j-settings-guide.md#range-and-memory-upgrade)
before changing server or session settings.

| Setting in lakehouse | Default | Meaning |
|---|---|---|
| instance_cache | on | Use the instance policy. Superusers can opt out to the private policy. |
| instance_cache_memory_kb | 512 MiB | Resident range ceiling for the instance, settable up to 1 TiB. Zero disables retention on the instance path. |
| instance_cache_dirs | '' | Where the instance cache keeps its cold ranges. Empty selects `$TMPDIR/lakehouse-cache` with the automatic limit: a tenth of a mount under 4 GiB, otherwise the larger of 4 GiB and a tenth, never above 32 GiB. `none` disables the disk tier. Otherwise `dir[:limit]` entries separated by commas; a limit is a size or a percentage of the mount and an omitted one the whole volume. Applies on reload ([21a](modules/21a-instance-ranges.md#disk-tier-on-mounts--2026-12-15)). |
| memory_budget | off | Enables the Linux tracked memory budget ([21a](modules/21a-instance-ranges.md#memory-budget--2026-12-15)): the owner keeps its ledger in shared memory. Preloaded, a restart to change; fixed at load otherwise. Never a session setting. |
| memory_total_kb | 0 | Limit in kB for tracked cache entries, owner transfer buffers and raw Parquet read buffers. With admission enabled the owner applies changes on reload and counts outstanding credit above the limit as debt. Zero prevents new positive grants. |
| memory_execution_reserve | 0.25 | Share of `memory_total_kb` reserved for execution. Execution may borrow unused retention capacity. Applied with the cap, on reload. |
| range_cache_memory_kb | 64 MiB | Private policy memory. Zero purges private data and bypasses both policies for this backend. |
| range_cache_disk_kb | 4 GiB | Private spill ceiling. Zero closes the spool and selects private memory only when the private memory limit is positive. |

The ordinary handle cache and metadata limits remain per backend.
A session bypass leaves other readers warm.

## Superseded · 2026-12-13

The earlier table assigned all retained data to individual backends.
It describes private operation. Instance ownership avoids reloading
the same projected data after a new connection or parallel worker starts.

## Superseded · 2026-12-30 · Proposed configuration

The old example mixed the real append retry control (default three retries)
with proposals for a default catalog, enable switch, file and task sizes,
retry backoff, orphan cleanup, maintenance queue, storage endpoints,
planning traces and a statement snapshot. They were never a usable
configuration block. Use the registered settings and explicit bindings.
