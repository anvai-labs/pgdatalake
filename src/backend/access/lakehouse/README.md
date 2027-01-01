# lakehouse FDW + managed TableAM — internals, testing, troubleshooting

**[Choose settings and check interactions](../../../../specs/lakehouse/modules/02j-settings-guide.md)**

**[Control staged read memory and temporary files](STAGED-READS.md)**
See how projected Arrow batches use memory, when they spill, and how
to check a query before changing server defaults.

### Observe reader candidates

On stock PostgreSQL 19 or the fork, load the extension first. Use a
superuser test connection and a foreign table with two integer or
bigint fields that map exactly to the source. Both observers default off.

```sql
BEGIN;
SET LOCAL client_min_messages = debug1;
SET LOCAL lakehouse.reader_shadow = on;
SET LOCAL max_parallel_workers_per_gather = 0;
SELECT count(*), count(qty), sum(qty) FROM batch_input WHERE region_id = 3;
ROLLBACK;
```

Look for `reader shadow scalar` at EOF. Compare `live` with `survivors`
to see how many rows a filter could spare PostgreSQL from converting.
Compare `nonnull` with the count of the value column. The current scan
still fills slots and PostgreSQL computes the answer. The observer
does extra CPU work and logs no sums. Byte fields describe logical
payload. `tiles` counts hypothetical groups of the observed tasks.
A missing line means no complete eligible observation. Unsupported
plans, helper delivery, overflow and early termination can all cause it.

The same switch reports `CTE spill shadow` when the grouped membership
rewrite already compares two eligible producers. The extra costs model
full rereads at the current `work_mem`. They use planner cost units.
Neither diagnostic changes the chosen plan or schedule.

For join counts choose one `lakehouse.join_count_mode`. The default
`off` skips collection. Only `estimate` can change planner rows.
Use `SET LOCAL lakehouse.join_count_mode = shadow` in a superuser
transaction for diagnostics. [Migration and scalar scan capture](../../../../specs/lakehouse/08-maintenance.md#43-join-counts)
describe the two retired switches and how to observe without sizing.
For filtered membership use shadow mode and the two explicit pinned
refreshes in the [join fixture](../../../test/lakehouse/fixtures/fdw-distinct-check.py).
Refreshes read data. The planner uses their transaction-local counts.
See [eligibility and limits](../../../../specs/lakehouse/modules/08d-join-cardinality.md#membership-observation).
Keep diagnostics off for performance measurements.

### Why are there still GET requests on a cache hit?

On the preloaded Linux fork, a cached Parquet range can still require
a one-byte GET to check current access and object identity. A HEAD
only returns metadata. Keep the default for prompt access checks.
All four ages are in seconds. See [how to migrate the old setting
and opt in to ten minutes for analytics](READER-AGES.md).

| Setting | Default | Affects |
|---|---:|---|
| `lakehouse.parquet_validation_ttl_sec` | 0 s | Parquet checks. A privileged operator can allow up to 600 seconds of reuse. |
| `lakehouse.metadata_validation_ttl_sec` | 300 s | Eligible stored metadata checks, up to 600 seconds effective. The manifest list still needs a check. |
| `lakehouse.catalog_table_ttl_sec` | 300 s | Eligible catalog table answers. |
| `lakehouse.catalog_config_ttl_sec` | 600 s | REST service configuration. Zero also prevents cross-statement table answers. |

A positive data age requires the instance cache and an eligible statement.
It can delay detection of revoked object access or deletion. A hit does
not extend the age. The owner can invalidate checks earlier. Compare a
plain SELECT and the statement form your client actually sends. SQL
EXECUTE and a prepared statement over the wire are distinct cases.
See [data check eligibility](../../../../specs/lakehouse/23-reader-reuse.md#checks-of-data-files-that-count-for-a-while--2026-12-27)
and the [settings reference](../../../../specs/lakehouse/modules/02i-settings-reference.md).

## Code and tests

This is the engineer-facing entry point for the two things this directory adds
**beyond core PostgreSQL**:

1. a **read-only FDW** (`lakehouse_fdw`) that reads external Apache Iceberg
   tables through a REST catalog (runs on stock PG and the fork), and
2. a **managed TableAM** (`USING lakehouse`) on the fork: tables stored
   natively as Iceberg, written through a staged publisher, read through a
   snapshot-exact "managed cut".

Design rationale and acceptance specs live in `specs/lakehouse/modules/`
(start at `modules/README.md`; managed visibility is
`modules/03-managed-visibility.md`). This file covers how the code actually
behaves, how to run the tests, and how to debug when it misbehaves.

What changed for someone who runs the extension, by version:
[notes for operators](RELEASE-NOTES.md).

## Enable capture for one diagnostic transaction

**Both collectors default to off on the fork.** As a superuser or a role
with the corresponding SET privileges, enable only what you need.

```sql
BEGIN;
SET LOCAL lakehouse.telemetry = on;
SET LOCAL lakehouse.scan_stats_sample_rate = 1;
-- Run an Iceberg query here.
COMMIT;
```

Commit restores the prior settings. A rollback discards the observations.
Use a writable transaction. A rate of 1 requests a table row and one row
per schema field for each eligible serial scan. These writes generate WAL
and can increase commit latency. No automatic cleanup runs for scan rows.
[Check build support, sample scans and manage retention](../../../../scripts/perf/capture-policy.md).

## Refresh clustered integer keys after ANALYZE

Use [`lakehouse.refresh_distinct`](../../../../specs/lakehouse/08-maintenance.md#41-refresh-clustered-integer-keys)
on UUID-bound, snapshot-pinned foreign tables when file sampling misses
key ranges. It reads the chosen columns across **every active file** and
updates local planner statistics. Only an explicitly authorized owner
can run it. A later ANALYZE can replace the estimates.

## Test the grouped membership planner rule

The rule defaults to **auto** on both hosts. On stock PG19, an administrator must
[preload the module or run `LOAD 'anvai_lake_fdw'` in the session](stock/README.md#opt-in-cte-pivot)
before planning the first statement. A setting alone cannot install the hook.
It covers foreign and managed tables.
Compare the default plan with a freshly planned control using
`SET LOCAL lakehouse.grouped_membership = off` inside a transaction.
Look for a grouped CTE with `count(DISTINCT …) > 1` in place of a pair-producing
self-join. `client_min_messages = debug1` shows the cost comparison. Use
`force` only to measure a legal alternative. Neither collector is required.
Refresh recorded statistics after changing a snapshot pin. Skew or correlated
values can make the estimate inaccurate.
[Eligibility, estimates and limitations](../../../../specs/lakehouse/19-query-shape-taxonomy-and-cost-model.md#entry-4-positive-membership-in-a-self-join)

## Source map

### C side (this directory)

| File | Responsibility |
|---|---|
| `fdw_plan.c` | FDW plan path: importable foreign tables, COUNT elision hooks, `lakehouse` reloption parsing |
| `fdw.c` | FDW handler, scan state lifetime, session open/close wiring |
| `fdw_exec.c` | FDW execution: scan startup, slots from the batch source, explain-only handling, demand-time upper COUNT |
| `read_planning.c` | The read-planning model both table faces size and cost a read through (`read_planning.h`): one sizing template with a strategy per face, the one scan cost, the parallel shape |
| `type_matrix.c` | Whether a PostgreSQL column receives every value of its Iceberg field (`type_matrix.h`): the conversion totality the foreign face proves an integer set and a pushed restriction against |
| `join_filter.c` | The runtime join-key filter of lakehouse scans, for both table faces: eligibility, attach at `ExecutorStart`, merge at build end, the pull, rescan and DSM moments, the list of column types a pruning may hide nothing of (`lakehouse_join_filter_column_native`), and the task step the batch source asks for either face (`lakehouse_join_filter_keeps_task`, `_next_tasks`, `_retry_unpruned`). A face registers a `LakehouseJoinFilterFace` (`join_filter.h`), embeds the filter in its scan state and asks the module for each column it projects; `join_bound.c` is the foreign face's plug |
| `top_filter.c` | The cutoff of `ORDER BY key LIMIT n` (`lakehouse.top_n_pruning`): decides which plans qualify, offers the keys of the rows a scan passes to the bounded Sort above it to the reader in batches, and has the reader install its cutoff at the task step of `join_filter.c`, whose faces and probe rules it uses. Asks the reader for the files with the best keys first, and shares that order with the workers. Hands over new keys before each batch, so that open files leave out rows too, and adds up those rows. Shares the tightest cutoff with the other workers. The reader keeps the n best keys (`core/anvai-io-plan/src/top_n.rs`) |
| `membership_filter.c` | The rows that `GROUP BY k HAVING count(DISTINCT v) > 1` needs (`lakehouse.membership_reduction`): proves the shape from the finished plan, asks the reader to reduce each file this process opens, publishes the two columns to parallel workers, which follow only that, and adds up what the readers did. Uses the faces of `join_filter.c`, so both kinds of table take the same path. The reader chooses the rows (`core/pgdatalake-core/src/parquet/reduction.rs`) |
| `batch_source.c` | The batches of one scan: claims or steps to the next task (asking the join filter), opens the file under the server's open limit, pulls nonempty batches, rewinds and closes, and words open and read failures. Keeps the totals both scans report. Names no face; the managed and the foreign scan use it, and the stock extension compiles it. `batch-source-check.c` is its scripted test |
| `scan_report.c` | What one lakehouse scan reports about itself, in one vocabulary for both table faces (`scan_report.h`): the files examined before manifest pruning and those it dropped, the task count, the run's rescans and row groups, the runtime join filter's lines, and the text of the `Lakehouse Projection` line; a face fills a report, and EXPLAIN's lines and the scan's telemetry record are both written from it |
| `helper_source.c` | A provider behind the batch source: reads a serial scan's files on CPU helper threads when `lakehouse.scan_helpers` asks, hands them join bounds that arrive late, names the reason when it declines, and counts what the helpers did for `EXPLAIN` |
| `row_builder.c` | The values of a table row from a batch (`row_builder.h`): the columns read and their projection, the conversion chosen per batch, and the memory that holds one row at a time. The foreign scan, the managed scan and foreign `ANALYZE` each embed a builder; which rows are visible and their TIDs stay with them. The stock extension compiles it |
| `batch_fill.c` | FFI batch → TupleTableSlot conversion (physical ordinals, delete filtering) |
| `tableam.c` | **The managed TableAM** (~4.6k lines): scan lifecycle, bound-table gate, executor admission, the demand-time managed-cut install, staged/delta row serving, rescan, DML staging, evidence function; its scan loop takes batches from `batch_source.c` and adds visibility, tombstones and TIDs |
| `managed_scan.c` | The managed face's `CustomScan` (`LakehouseManagedScan`): the planner hook and its parallel twin, the `ExecutorRun` hook that decides whether a statement may use workers, and the managed plug for the runtime join filter |
| `managed_credentials.c` | Loads credential material from a role's user mapping on the `lakehouse_publication_credentials` wrapper; purposes are exact-matched (`send` / `lookup` / `read`) — one purpose never serves another |
| `managed_send.c` | Publication admission on the send side: claim intent, single-attempt submission helpers |
| `managed_lookup.c` | Publication lookup/reconciliation after a lost catalog reply |
| `agg_pullup.c`, `count_exists.c`, `reader_quals.c` | Correlated aggregate matching and application for both PostgreSQL builds. |
| `cte_pivot.c` | Shared admission checks and query transformation for grouped CTE self-joins. |
| `grouped_membership.c` | Prove key-only membership, estimate paired and grouped work and emit a grouped producer. |
| `planner_rewrites.c` | CTE settings, cost comparison and scope, stock planner registration, hook chaining and prepared plan dependencies. |
| `managed_count.c` | Managed COUNT and fork-specific planner hooks. Eligible bound counts use the managed cut and otherwise fall back to the ordinary scan. |
| `publish_policy.c` | When a staged table publishes: the age and size rules, and their values from the table, its foreign server or the instance |
| `publisher.c` | The staged publication worker entry points (claims → provider append → ledger transition) |
| `lakehouse_sql.c` | SQL-callable C functions that are not tied to scans |
| `core/` | **Rust core** (`pgdatalake-core`): catalog/storage clients, scan planning, Parquet, and the FFI surface below |

### Rust core (`core/pgdatalake-core/src`)

| Module | Responsibility |
|---|---|
| `ffi/managed_read.rs` | `pg_datalake_managed_read_*`: observe (one bounded catalog observation, certifies main ancestry), pin accessors, `select_cut` (compatible-pin overlay selection), `plan_exact` (consumes the observation into a scan session), `prove_pending` (#88 head-only verifier) |
| `ffi/native_send.rs` | Publication append proposal/submission FFI |
| `managed_visibility/` | `ancestry.rs` (certified pin chain), `pending.rs` (`prove_pending_head`: verifies an authorized publication against fresh metadata; cumulative segment IDs **only** when the attempt equals the certified head) |
| `catalog/segment_note.rs` | The note a published snapshot carries about its ledger segments: its two forms, its size and the batch that follows from it |
| `scan.rs` / `table_reader.rs` / `session.rs` | Pin-scoped scan planning and delete resolution, the reads of one catalog's tables, and the host's client that adds the writes |
| `writer.rs` / `snapshot_write.rs` | Staged append payload assembly (sealed segments) and prepared snapshot proposals |
| `publication_claim.rs` / `publication_transport.rs` / `publication_worker.rs` | Claim records and their catalog trait, single-attempt HTTP transport, and the worker loop behind the reply-loss barrier |

The header of the C interface is generated by `cbindgen`. Exported
functions, public constants and the types in a signature appear by
themselves; `[export] include` in `cbindgen.toml` names only a type that C
uses and no signature shows. The interface is private to this directory's C
code, and each export needs a caller there
([01](../../../../specs/lakehouse/01-architecture.md), decision D2). Never
hand-edit the generated header.

### Extension SQL (migrations = behavior)

`lakehouse--0.1.sql` (the install script) and every later
`lakehouse--<from>--<to>.sql` upgrade script are authoritative for ledger
schema and SQL functions. The pre-release versions 1.0 through 1.48 collapsed
into 0.1 on 2026-12-17: `lakehouse--0.1.sql` creates exactly what a fresh 1.48
install did, `lakehouse--1.48--0.1.sql` moves a 1.48 database to 0.1 without
changing an object, and an older installation updates to 1.48 with an older
build first (or drops and re-creates the extension). Version 0.2
(`lakehouse--0.1--0.2.sql`) confirms a bound carrier that a lost WAL tail
orphaned, or refuses one it cannot attribute, and 0.3
(`lakehouse--0.2--0.3.sql`) stamps each member of a new bound carrier, caps
a bound claim at 256 members and holds a refused operation until the
operator releases it, and 0.4 (`lakehouse--0.3--0.4.sql`) adopts the members
a carrier of this ledger already holds and releases the claim for the
remainder, and 0.5 (`lakehouse--0.4--0.5.sql`) enrols a drained table
again as a new lineage anchored at the lake's head, so its reads leave the
overlay (04b, "A lost tail on a bound table"), and 0.6
(`lakehouse--0.5--0.6.sql`) adds the publisher worker's state table, its
backoff rule and the `lakehouse.publication_status` view (04c), and 0.7
(`lakehouse--0.6--0.7.sql`) shows each table's own publish policy there and in
`lakehouse.publish_policy()`, and 0.8 (`lakehouse--0.7--0.8.sql`) adds the
read-only `lakehouse.orphan_candidates()` report (module retention, step 2),
and 0.9 (`lakehouse--0.8--0.9.sql`) gives the last SQL functions the fixed
`search_path` that the others have (doc 09), and 0.10
(`lakehouse--0.9--0.10.sql`) lets the anchored enrollment refuse a table with a
published base, since a publish now deletes the ledger rows it published
(spec 15 §4.3), and 0.11 (`lakehouse--0.10--0.11.sql`) lets
`lakehouse.set_table_option` set a managed table's publish options in its row
of `lakehouse.managed_tables` (04c), and 0.12 (`lakehouse--0.11--0.12.sql`)
its four writer options too (doc 02), and 0.13 (`lakehouse--0.12--0.13.sql`)
its write mode (spec 15 §3.7), and 0.14 (`lakehouse--0.13--0.14.sql`) its two
Bloom filter options (module 05e), and 0.15 (`lakehouse--0.14--0.15.sql`)
carries these settings through a dump and restore (module 03), and 0.16
(`lakehouse--0.15--0.16.sql`) warns when `auto_publish` is turned on where no
publisher runs (04c). A library older than 0.13 does not read that
mode: before going back, give each such table the option
(`ALTER TABLE ... SET (write_mode = ...)`). A library older than the rule of 0.10 can
count such a table wrongly:
see "Superseded" in spec 15 before going back, and update the extension in
every database when the new library is loaded. A
library older than 0.7 knows neither the two
options nor the wider range of the instance's settings, and cannot open a table
that sets one: before going back, reset them on the tables, the servers and the
instance as module 04c lists
([04c](../../../../specs/lakehouse/modules/04c-publication-scheduler.md#where-a-tables-values-come-from)).
The next SQL change adds the
next upgrade script and moves `default_version`, as before. The stock
package did the same: `stock/lakehouse--0.1-fdw.sql` is what 1.5-fdw
created, with the bridge `lakehouse--1.5-fdw--0.1-fdw.sql`. Key objects:

- `managed_capture_state` / `managed_capture_bindings` / `managed_read_anchors` — enrollment ledger (active binding + generation, lineage, anchor snapshot)
- `lakehouse_delta_segments` — staged, **sealed** segments awaiting publication (payload immutable)
- `publication_attempts` / claims — durable publication state machine; from 0.2 a bound carrier that a lost WAL tail orphaned is confirmed by lookup instead of being sent again, and `load_managed_publication_chain` reads `publication_verified_recency` for the lineage's newest verified snapshots (04b, "A lost tail on a bound table")
- `managed_read_grants` + `grant/revoke_managed_read` + `admit_managed_read(regclass, regrole)` — operator read grants and executor admission (SECURITY DEFINER; the `reader` argument is the CHECKED role, so a definer view cannot widen admission)
- STABLE helper functions that are snapshot-exact under pushed snapshots: `get_managed_read_scope`, `get_managed_read_visible_segments`, `get_managed_read_additions`, `get_managed_read_pending_head`, `load_managed_read_overlay`, `get_managed_read_segment_retention`

## The two read paths

### External (FDW) path

The FDW plans from PostgreSQL statistics by default. Plain EXPLAIN skips
execution-time mapping and scan open. Normal execution resolves the
effective mapping and opens the pinned session at BeginForeignScan.
An eligible upper COUNT carries its selector into execution and opens
its session on the first demand. An ordinary scan beneath LIMIT can be
initialized before the executor asks for any rows.

### Managed (TableAM) path — the life of a bound scan

1. **scan_begin** (`tableam.c:~1850`): bound gate runs *before* identity
   decode — bound tables must not resolve the querying user's mapping.
   Catalog-local declines (each 0A000, zero origin requests): parallel plans,
   scan keys, inheritance, RLS, own staged writes, non-staged write modes.
   Then **admission**: `lakehouse.admit_managed_read(rel, checked_role)` under
   the ledger owner's context, using the statement's active snapshot.
   Unadmitted → historical 0A000.
2. **Demand-time cut install** (`install_managed_cut`, first `getnextslot`):
   `EXPLAIN`/`LIMIT 0` never reach it; every failure precedes the first row.
   - **Step 0 — preflight (zero origin contact):** `get_managed_read_scope`
     (STABLE → honors pushed snapshots) probed under BOTH the statement's
     registered snapshot and a fresh one. A reader whose snapshot predates a
     binding rotation fails 55000 *before* the observation makes a request.
   - **Step 1 — observe (the only catalog contact):** one bounded GET with
     `purpose=read` credentials; certifies the pin ancestry.
   - **Step 2 — fresh-proof frame:** registered fresh snapshot
     (`RegisterSnapshot(GetLatestSnapshot())`), owner-switched. Direct grant
     recheck (see snapshot rules below), certified addition chain, pending-head
     proof. Head moved past the accepted child → fallback to retained parent
     with the full overlay, `proved=false`.
   - **Step 3 — statement frame:** the *registered statement snapshot*: visible
     segments + payload retention.
   - **Steps 4–6 — select, overlay, plan:** pure-FFI compatible-pin selection;
     sha256-verified overlay payloads into the staged-delta side; `plan_exact`
     consumes the observation into the scan session.
3. **Serving:** own staged rows → staged deltas (overlay, `delta_loaded=true`
   even when empty — prevents double-serve of unpublished segments) → base
   tasks. **rescan rewinds with zero re-admission and zero catalog
   resolutions**; `cut_installed` guards the install. Backward fetches on a
   scroll cursor come from the Sort tuplestore (so rescan drills need an
   open statement: cursor + nested loop whose *inner* side is the scan).
4. **release:** drops the read observation, closes delta handles.

### COW mutations (UPDATE/DELETE on published rows)

`lakehouse_tuple_update` / `lakehouse_tuple_delete` (tableam.c) capture a
**tombstone** of the observed file/ordinal — UPDATE also stages the
replacement row — and PRE-COMMIT (`lakehouse_xact_callback`) rebuilds each
touched file without the tombstoned rows and commits **one overwrite
snapshot** (`pg_datalake_write_commit_overwrite`) with assert-ref
requirements.

Outcome codes: `0A000` unsupported profile (delete-bearing source snapshot,
`SELECT … FOR UPDATE`, two-phase); `55000` unaddressable row (inserted in
this transaction, or committed-unpublished under staged append); `40001`
the commit base moved — the concurrent external writer wins, no partial
state; `40003` ambiguous remote commit (lookup-only recovery, never
re-appends), or a moved base after another table of the transaction was
committed. Routing-by-inspection ("does the
row live in the base or in staged rows?") decides *which* subsystem handles
the row; the commit assertion decides whether it *may* — a pre-read alone
is TOCTOU-unsafe.

**Operator caveat:** every COW mutation rewrites the files it touches.
Mutation volume grows dead bytes and file counts until compaction/optimize
lands (M4). Reads stay exactly correct at every snapshot — this is an
administration concern (the heap-bloat→vacuum trade, in Iceberg form), not
a correctness limit. Batch point mutations; watch small-file debt.
Contracts: [spec 18 §3a–3c](../../../specs/lakehouse/18-anvai-lake-dml.md);
boundary fixture: `cow-boundary-check.py`.

Error codes: 0A000 unsupported shape / unadmitted · 42501 grant structure
rejected · 55000 admission/scope changed under the scan or no compatible cut ·
54000 budgets exceeded. **Segments are sealed** — the 55000-consistency shape
is rotated scope, never payload reclamation.

## Snapshot discipline (read this before touching SPI)

There are three distinct snapshots and they must not be confused:

| Snapshot | Who | Governs |
|---|---|---|
| Statement/registered snapshot | the reader's transaction (held under RR) | which local ledger rows and *data* the statement sees; visible-segment/overlay loads |
| Fresh snapshot | `RegisterSnapshot(GetLatestSnapshot())` inside install | whether the operator's grant/enrollment **still stands right now** (authorization is a point-in-time decision, deliberately not part of the reader's repeatable view) |
| Catalog pin | Iceberg `snapshot_id` in the REST catalog | which Iceberg data files the cut reads (parent pin, child pin, overlay members) |

**The VOLATILE-SQL-function trap (cost a real bug — #93 review F1):** a
`LANGUAGE sql VOLATILE` function's body is executed by
`executor/functions.c` with `PushActiveSnapshot(GetTransactionSnapshot())`.
In a REPEATABLE READ scan that is the *held* snapshot — **no matter which
snapshot the caller pushes** via `SPI_execute_snapshot`. A revoked grant
therefore stayed invisible to a recheck that called
`admit_managed_read`, while the *direct* query on `managed_read_grants`
(whose heap scans use the pushed snapshot) saw it. Rules:

- For snapshot-exact reads, **inline the SQL in the `SPI_execute_snapshot`
  call**. Only STABLE/IMMUTABLE functions honor the pushed snapshot.
- `admit_managed_read` cannot be made STABLE: it calls volatile
  `clock_timestamp()`.

**SPI frame rules (each of these cost a segfault once):**

- Never run a second `SPI_execute*` in the same frame before consuming the
  previous query's `SPI_tuptable`/`SPI_processed` — the second call clobbers
  both. Read results *before* the next query.
- Guard `SPI_getvalue`/`SPI_getbinval` on `SPI_processed` — indexing
  `vals[0]` of an empty result is `heap_getattr(tup=0x0)`.
- Anything consumed after `SPI_finish` must be allocated with
  `MemoryContextAlloc(scan_context, …)` *inside* the frame (or copied there
  after): `SPI_connect` switches to the procedure context and `SPI_finish`
  **deletes it**. `palloc` after an `SPI_execute` call lands in the frame
  context and dies with it; `repalloc` keeps the chunk's original context.
- Snapshot stack balance: every `PushActiveSnapshot` needs exactly one
  `PopActiveSnapshot`; `RegisterSnapshot` before `PG_TRY`, unregister in
  the epilogue. An orphaned pop crashes later, at `PortalRunSelect`, far
  from the cause.

## Testing

### Regression suite (fast gate)

```
ninja -C build3 src/backend/access/lakehouse/lakehouse.so
meson test -C build3 --suite postgresql:lakehouse   # 11 subtests
```

### Fixture drills (`src/test/lakehouse/fixtures/`)

Each `*-check.py` proves one behavior end-to-end through ordinary SQL against
a fixture cluster (Lakekeeper-compatible REST gateway, MinIO, Trino). Common
environment:

```
export PGHOST=/tmp/anvai-managed-cut-host PGPORT=5599
export PATH=/path/to/build3/tmp_install/usr/local/pgsql/bin:$PATH
export LD_LIBRARY_PATH=/path/to/build3/src/interfaces/libpq   # psql needs built libpq
python3 <check>.py --worker <repo>/src/backend/access/lakehouse/core/target/release/examples/bound_publication_fixture
```

The fixture server runs from `build3/tmp_install` — **it loads whatever
`lakehouse.so` is installed there**, not your working tree.

Key drills: `managed-cut-sql-check.py` (the managed-cut drill: held-snapshot
trio with exact pin/overlay evidence, rescan-retained-cut, mid-window
revocation, nested SPI, rotated-scope 55000), `managed-capture-binding-check.py`
(enrollment/rotation/WAL recovery; run with `--provider --restart-fixture "$PGHOST/data"`),
`fdw-count-check.py` (stock read-only package; needs a separate stock
cluster), `publication-*-check.py` (send admission/claims/discovery/ledger),
`catalog-reply-loss-check.py` (the lost-reply barrier).

Gotchas baked into the drills: held RR sessions need an immediate
`SELECT 1` to pin their snapshot; held sessions' AccessShare locks block
rotation's ACCESS EXCLUSIVE (commit them first); a login runner returns
*lists of lines*; keep `client_min_messages` at default in asserted sessions
or DEBUG lines break error-marker assertions.

## Troubleshooting playbook

**"My fix isn't running" — stale `.so`.** The single most common trap. The
server loads `build3/tmp_install/.../lakehouse.so`. After editing C code:
build → `meson test -C build3 --suite postgresql:setup` (installs) → restart
the fixture server → verify:

```
ls -la build3/src/backend/access/lakehouse/lakehouse.so \
      build3/tmp_install/usr/local/pgsql/lib/x86_64-linux-gnu/lakehouse.so
# prove what a backend actually loaded:
psql -c "SELECT pg_backend_pid()" -c "LOAD 'lakehouse'" -c "SELECT pg_sleep(15)" &
grep lakehouse /proc/<pid>/maps
```

**"Revoked/expired reader still sees rows."** Check the visibility layer
first: `SELECT xmin::text::bigint, revoked FROM lakehouse.managed_read_grants …`,
compare against `txid_current()` of the revoking transaction, and remember
the VOLATILE trap above. Server-side forensics: restart the fixture server
with `-c log_min_messages=debug1` and read `server.log` (client-side
`client_min_messages = debug1` pollutes runner assertions — prefer
server-side).

**Per-scan evidence.** `SELECT lakehouse.managed_read_cut_evidence()` returns
the backend-local `{"pin", "proved", "overlay"}` of the last installed cut —
read it in the same batch as the scan it should explain.

**Savepoint anomalies (3B001 "savepoint does not exist") during drills** are
almost always a *downstream symptom* of an earlier unexpected error in the
same session (the abort path consumed the subtransaction stack). Fix the
first unexpected error; the savepoint error follows.

**Catalog I/O counts.** The drills assert exact GET/POST counts through the
gateway. A scan's observation is the only reader-side GET; the writer's
publication is the only POST. Extra requests = a double-open or an
unintended resolution.
