# Choosing lakehouse settings

Start with a symptom. Pick one row, check its prerequisites, and measure
before combining changes. Names here omit `lakehouse.`. The
[reference](02i-settings-reference.md) gives defaults, bounds, privileges
and version differences. This guide uses a preloaded Linux PostgreSQL 19
server. The [SQL surface](../02-sql-surface.md#5-gucs) also covers table
and server options.

| Goal | Start here | Verify |
|---|---|---|
| Reduce repeat reads | [Freshness](#freshness) and [cache capacity](#cache-capacity) | Separate catalog requests, validation probes, range hits and bytes. |
| Use more of a machine | [Workers and I/O](#workers-and-io) | Compare planned and launched workers, helper grants and simultaneous queries. |
| Read less data | [Parquet](#parquet) | Compare bytes and rows under both LIMIT and a full read. |
| Avoid spilling or admission failures | [Memory](#memory) | Locate the sort, hash, staged overflow or failed reader grant. |
| Fix a poor plan | [Statistics](#statistics) and [rewrites](#rewrites) | Compare estimated and actual rows on a fresh plan. |
| Control files and visibility | [Writing](#writing) and [publication](#publication) | Check table overrides and the publisher's own configuration. |
| Diagnose work | [Observation](#observation) | Keep expensive diagnostics out of the timed control. |

Load the module in the connection you will measure. An accepted SET
alone can be an unused placeholder on stock PostgreSQL. Check registration
and source. This query omits directory and database values by design.

```sql
SELECT lakehouse.version();
SELECT name, CASE WHEN vartype <> 'string' THEN setting END AS value,
       unit, context, source, pending_restart
FROM pg_catalog.pg_settings
WHERE name LIKE 'lakehouse.%'
ORDER BY name;
```

Use `SET LOCAL` inside BEGIN for a reversible session experiment. Replan
and start a new scan. A paused cursor, prepared plan or background worker
can still use earlier decisions. Compare the same snapshot, role and SQL.
Track request counts and response bytes separately. Fewer GETs can mean
larger transfers.

## Freshness

[Four ages and upgrades](../../../src/backend/access/lakehouse/READER-AGES.md) ·
[Reuse contracts](../23-reader-reuse.md) ·
[Catalog retention](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/config_cache.rs)

| Settings | What changes together |
|---|---|
| `reuse_scope` | `statement` lets eligible scans share a walk. `off` shares only the catalog's answer, so that a statement still reads one snapshot of each table, and prevents age-based reuse that needs this scope. Backend REST configuration can still be reused. |
| `catalog_config_ttl_sec` | Seconds for REST routes and storage defaults. Zero disables retention across statements and also prevents kept table answers. A change drops both stores. Responses vending storage credentials are excluded. |
| `catalog_table_ttl_sec` | A plain eligible SELECT can reuse a catalog table pointer only while both the table answer and its configuration are fresh. Zero asks again per statement. A new external snapshot may otherwise remain unseen. |
| `reuse_metadata`, `reuse_max_bytes` | Choose a validation method and a per-backend byte limit for retained metadata. `off` bypasses it. `auto` checks one byte and identity. `auto_prefix` uses a conditional prefix up to 2 KiB. `validate` needs a qualified provider with conditional 304 support. The automatic modes also need positive `cache_max_bytes_kb`. |
| `manifest_validation_concurrency` | Increase only for retained manifests in interruptible `auto_prefix` scans. One checks serially. This cannot accelerate a cold fetch or a check already covered by the metadata age. |
| `metadata_validation_ttl_sec` | Reuse eligible checks of stored manifests and UUID-named metadata. The manifest list still needs checking. Zero requires fresh checks. On stock 17/18 this affects the study only. |
| `parquet_validation_ttl_sec` | Reuse eligible Parquet access checks through the shared Linux cache. Keep zero for fresh checks. An administrator can choose up to 600 seconds for trusted analytics accepting that deleted or revoked data may still be readable during the window. No skipped checks on 17/18. |
| `range_validation_prefix` | A larger conditional data probe can help when tiny responses have high latency. Short objects keep a one-byte GET. This changes a probe's bytes, independently of whether the age permits skipping it. |

**Two useful controls.** To force new table lookups but keep configuration,
set just `catalog_table_ttl_sec = 0`. To measure validation overhead on retained
ranges, leave capacity unchanged, disable the validation study and compare
data ages 0 and 600 in an authorized test. Keep catalog ages fixed. A zero
validation age still permits serving the validated bytes.

## Cache capacity

When Parquet metadata retention is enabled, parsed descriptors may
use up to **13% of the Lakehouse block budget per backend**. At the
256 MiB default that is about 33.28 MiB. Raw blocks can use all
unused capacity. PostgreSQL `shared_buffers` is separate.

[PostgreSQL attachment checks](../../../src/backend/access/lakehouse/instance_cache.c) ·
[Range ownership and counters](21a-instance-ranges.md) ·
[Estimating demand and headroom](21e-cache-sizing.md#estimate-from-observations)

| Settings | What changes together |
|---|---|
| `cache_max_bytes_kb` | Per-backend block limit from 0 to 4194304 kB. Any positive value enables the cache. Zero evicts blocks and bypasses block lookups, validated data ranges and automatic metadata reuse. [Upgrade from two settings](#block-cache-upgrade) |
| `parquet_metadata_cache` | Experimental. Leave `off` for normal reads. With a positive block limit and eligible manifest-length reads, `shadow` retains and compares but still parses. `footer` reuses exact footer parses. `full` also retains eligible page indexes and Bloom filters on demand. The modes share the block budget and keep the same access checks. For diagnostics and limits see [21b](21b-parquet-metadata.md#evidence-and-rollout). |
| `skip_file_head` | Use the manifest length for eligible data and deletion-vector opens. A conflicting length is an error. Turning this off also loses the shared range path. A HEAD returns metadata and cannot prove body access. |
| `range_cache_memory_kb`, `range_cache_disk_kb` | Private Parquet memory and Linux spill per backend. Zero memory purges private memory and spill and bypasses shared ranges. Zero disk closes the private spool and bypasses shared ranges. Positive private memory can still serve ranges in that case. |
| `instance_cache`, `instance_cache_memory_kb` | Off selects private retention. Shared use requires positive limits for blocks, private memory, private disk and owner memory, statement sharing, manifest length and eligible mapped credentials. A missing grant or unsupported binding can still bypass sharing. |
| `instance_cache_dirs` | Configure shared spill on the server and reload. Empty selects an automatic temporary directory. `none` disables the shared disk tier. Explicit entries use `dir[:limit]` separated by commas. Protect the volume as table data. A client SET cannot reconfigure an existing owner. |

Setting `lakehouse.cache_max_bytes_kb = 0` keeps the block hit, miss and
fetch counters. Resetting the limit or rolling back a local change
restores the budget. Evicted blocks stay cold. Validated ranges and
stored metadata keep their own budgets. Zero bypasses those ranges and
[automatic metadata validation](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/validate.rs)
without purging either store. Explicit `reuse_metadata = validate` can
still probe stored metadata.

For a shared RAM-only study use `instance_cache_dirs = 'none'` with
positive private limits. If *all* private spill is forbidden set
`range_cache_disk_kb = 0` too and expect to lose the shared path.
Disabling lakehouse retention does not clear host or provider caches.

## Workers and I/O

[Participant limits](../../../src/backend/access/lakehouse/read_planning.c) ·
[Helper eligibility](../../../src/backend/access/lakehouse/helper_source.c) ·
[Open grants](../../../src/backend/access/lakehouse/reader_admission.c)

| Settings | What changes together |
|---|---|
| `scan_parallelism` | One is serial. Zero uses the detected CPU count less one, with a floor of one. A positive cap includes the leader on a parallel plan. An explicit PostgreSQL per-Gather limit also caps the workers. |
| `scan_helpers`, `scan_helper_server_limit` | Zero requests no CPU threads. An eligible serial plan may use helpers up to the requested, participant, task and available server limits. The server limit defaults to twice the detected CPU count. The backend then collects batches. Helpers do not stack on a parallel scan. A per-Gather value of zero or a participant cap of one disables both routes. |
| `file_open_concurrency`, `file_open_server_limit` | The first widens a single reader after continued demand. Helpers request opens for idle helpers. Both compete for shared open permits. Increasing a request cannot raise the server limit. |
| `catalog_concurrency` | Overlap independent catalog table lookups in eligible plans and statements. One serializes them. This does not control object reads. |
| `transport_pool` | Reuse direct S3 connections on scoped reads. Compare connection overhead while holding file and range widths fixed. It provides no authorization or payload reuse. |

On 16 detected CPUs, automatic width allows at most **15 participants**
including the leader, hence at most 14 process workers per scan before
pool and planner limits. Check `max_worker_processes`, `max_parallel_workers`
and the **source** of `max_parallel_workers_per_gather`. Explicitly setting
it to 2 caps workers at two even though the implicit default also displays
2. Lowering `min_parallel_table_scan_size` can increase requested width.
A busy pool or a serial plan can still launch none.

## Parquet

[Window choices](02e-read-window-policy.md) ·
[Group geometry](02h-parquet-fetch-planning.md) ·
[Shared resolution](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_policy.rs)

| Settings | What changes together |
|---|---|
| `read_window_growth` | `off` keeps ordinary windows. `on` permits immediate growth. `auto` waits for continued demand. `budgeted` also divides retained growth space across wider projections. `bulk` permits earlier suffix and eligible first-file reads. Test the waste on early stop. |
| `read_coalescing`, `parallel_small_ranges`, `range_prefetch_concurrency` | Merge adjacent reads, overlap bounded small reads, or limit in-flight range windows per continued file. These operate at different stages. Width one serializes prefetch. Missing interrupt support suppresses speculative work. |
| `parquet_range_gap_bytes`, `parquet_whole_group_threshold_bps` | For eligible continued groups, bridge small gaps or fetch a whole compressed span when required coverage strictly exceeds the threshold. 8,000 means over 80%. 10,000 disables whole-group expansion. Zero gap still permits adjacency. |
| `decode_batch_rows` | Target Arrow decode rows in a new scan. Wider projections and more open files increase memory per batch. Compare peak grants and time to first row. |
| `metadata_aggregates` | Default off. On, `min` and `max` of integers and `count(column)` of a whole foreign table read no data file where [every file proves the answer](06r-scan-predicates.md#aggregates-from-file-statistics). Turn it on only if every writer of the table records its smallest and largest integers as the bounds. Iceberg Java and PyIceberg do for values they write themselves. Files imported with `add_files` keep the bounds of the tool that wrote them, also after a rewrite that copies row groups. A wider bound gives a wrong answer without a sign. Turning it off applies to cached plans at once. |
| `top_n_pruning` | Default off. On, `ORDER BY key LIMIT n` over one table [skips files beyond the n best keys read so far](06r-scan-predicates.md#files-beyond-a-top-n-cutoff). The key is an integer or date column. With NULLS FIRST, the default of DESC, a file that may hold a NULL is read. It reads the files with the best keys first, and leaves out rows beyond the cutoff before it converts them. It helps most where files hold separate key ranges. Needs `rowgroup_pruning`. |
| `membership_reduction` | Default on. `SELECT k ... WHERE k IS NOT NULL GROUP BY k HAVING count(DISTINCT v) > 1` over one table [sorts only the rows that can decide a key](06r-scan-predicates.md#rows-a-distinct-value-test-needs). Both columns are `integer` or `bigint`. It helps where equal keys stand together in the files, and a batch where they do not is read in full, at [up to about 2 percent more time](06r-scan-predicates.md#rows-a-distinct-value-test-needs). Serial scans and parallel workers do it, scan helpers do not. Turn it off to see an error for every stored value that its column cannot take: one in a row that is left out raises none. |
| `rowgroup_pruning`, `join_key_pruning` | Keep both on for eligible hash-probe pruning from completed build keys. The first also gates static pruning and some managed projections. Disable the second alone to isolate runtime pruning. SQL quals still apply. |

## Memory

[Tracked grants](21a-instance-ranges.md#memory-budget--2026-12-15) ·
[Staged read and spill](../../../src/backend/access/lakehouse/STAGED-READS.md)

| Settings | What changes together |
|---|---|
| `memory_budget`, `memory_total_kb`, `memory_execution_reserve` | Enable admission at startup on preloaded Linux. Set a positive tracked limit and a fraction reserved from retention, both reloadable. At 8 GiB and 0.25, retention can use at most 6 GiB. Execution can borrow unused space. Zero total under admission can prevent a scan obtaining even its minimum grant. |

The ledger covers tracked buffers. Leave room for PostgreSQL, Rust
allocations outside the ledger and other processes. Check SQLSTATE
`53400` against active opens and paused cursors. `budgeted` window growth
also works with admission off. For temp files inspect PostgreSQL
`work_mem`, `hash_mem_multiplier` and `temp_file_limit`. The staged
Arrow prefix has a per-scan work memory limit. Larger range caches
cannot fund PostgreSQL sort and hash allocations.

## Statistics

[Planning sources](06d-planner-statistics-sources.md) ·
[Foreign table sizing](../../../src/backend/access/lakehouse/fdw_plan.c) ·
[Join collection](../08-maintenance.md#43-join-counts)

| Settings | What changes together |
|---|---|
| `stats_source`, `stats_memo_tables` | Dynamic planning consults snapshot metrics and fills gaps from recorded statistics. The per-backend FIFO memo saves work on unchanged pointers. Zero disables that memo. Recorded planning uses PostgreSQL statistics. Keep the row mode at default to exclude its extra lookup. |
| `analyze_budget_mb` | Target MiB sampled during foreign ANALYZE. Raise it for skew or keys clustered in unsampled files. It does not limit normal scans. |
| `plan_rows_mode` | For foreign tables with dynamic statistics off and no usable catalog row estimate, `metadata` lets a superuser try an additional snapshot lookup. `default` leaves the fallback alone. Dynamic planning takes precedence. |
| `plan_rows_max`, `plan_rows_scale` | Shared sizing checks the raw snapshot count against the maximum **before** scaling. Above the maximum it declines the estimate. A multiplier can still produce a larger final value. Leave scale at one without calibration. |
| `group_estimates` | Collect paired integer statistics during a qualifying two-column distinct refresh for grouped estimates. This estimates groups, separately from how many join rows enter grouping. |
| `join_count_mode` | `off` leaves sizing alone, `shadow` explicitly observes eligible joins at DEBUG1, `estimate` can change scalar inner join rows. Use a dedicated superuser transaction and fresh plans on two pinned inputs. Composite observation requires explicit refreshes. |
| `join_count_capture`, `join_count_session` | Capture can collect scalar evidence from complete serial scans in shadow or estimate mode. Only sizing evidence can survive commit. For reuse set session retention before collecting both sides on one dedicated connection. Reset it and discard plans before returning that connection. |

## Rewrites

[Query shapes](../19-query-shape-taxonomy-and-cost-model.md) ·
[Planner switches](../../../src/backend/access/lakehouse/planner_rewrites.c)

| Settings | What changes together |
|---|---|
| `agg_pullup` | Permits eligible correlated aggregate and count-existence rewrites. Compare SubPlan loops before and after. Unsupported shapes decline. |
| `cte_predicate_pushdown`, `cte_pivot` | The first pushes shared discriminator restrictions into a multiply used producer. The second folds eligible per-reference tests into conditional aggregation. Test individually and together because one rewrite can change the other's input. |
| `cte_stats_hook` | Supplies planner statistics for eligible discriminator and group-key columns of a shared CTE. Independent of performing either rewrite. All three CTE controls default off on stock 19. |
| `grouped_membership` | `auto` compares eligible grouped and repeated work. `force` bypasses the cost preference only. `off` gives the ungrouped control. Inspect the producer and actual rescans. |
| `nestloop_guard` | Discourages repeated remote inner scans where a safer join path exists. This does not disable all nested loops. Check the inner loop count and materialization. |

## Writing

[Writer precedence](../02-sql-surface.md#writer-options-on-managed-and-foreign-tables) ·
[Commit and staging](../../../src/backend/access/lakehouse/fdw_modify.c)

| Settings | What changes together |
|---|---|
| `write_mode` | Managed `cow` uses copy-on-write. `staged` records changes locally for later publication. Check the table option, then the managed settings row, before the session fallback. |
| `direct_stage_max_size` | Controls buffering of a direct append. Zero streams immediately. This is separate from the managed staged ledger and from read spill. |
| `commit_retries` | Additional attempts after an eligible append requirement conflict. Zero means one attempt. Overwrites and direct appends based on published staged rows do not retry in the writer. |
| `target_file_size`, `parquet_compression` | Target file size and codec affect future files. A table option wins over the corresponding Iceberg property. Session fallbacks apply to direct writes. Staged publication uses fixed writer defaults as its fallback. |
| `parquet_row_group_rows`, `parquet_row_group_size` | Row and uncompressed byte bounds apply together. A wide row may reach the byte budget first. Smaller groups can help pruning at the cost of more metadata. Row count is a local option. |
| `managed_rls` | The fork also requires table opt-in, enforced row security and an eligible capture-bound read. A server reload alone cannot enroll a table. See [row security](03c-managed-rls.md). |
| `managed_rls_read_hints` | Default off. After server reload, eligible protected v2 scans may narrow columns, groups and indexed pages when `rowgroup_pruning` is on. Keep off if timing or range access could disclose policy selectivity. Reload off to withdraw the hint on the next execution. All RLS checks remain mandatory. |
| `managed_v3_tombstone` | Permits a narrowly certified local single-row v3 deletion on an enrolled anchor. It grants no general v3 rewrite or publication capability. |

## Publication

[Rule selection](../../../src/backend/access/lakehouse/publish_policy.c) ·
[Worker scheduling](../../../src/backend/access/lakehouse/publisher.c)

| Settings | What changes together |
|---|---|
| `publisher_enabled`, `publish_database` | At preload select whether the background publisher starts and which database it uses. Stock 19 needs an explicit database. Restart after changing these. |
| `publish_max_delay`, `publish_target_bytes` | Either the oldest committed segment's age or the staged payload size can make a table due. Use -1 to disable a server rule. Valid positive limits start at 5 seconds and 1 MiB. Table option, managed settings row, foreign server and instance resolve each field in that order. Use table `auto_publish = off` for manual publication. |
| `publish_max_lag` | Fallback cycle interval. An earlier age deadline can shorten the wait. Even zero retains a minimum pause. Configure the worker through server settings and reload. A client SET does not retime that process. |

## Observation

[Reader diagnostics](../../../src/backend/access/lakehouse/README.md#observe-reader-candidates) ·
[Telemetry implementation](../../../src/backend/access/lakehouse/telemetry.c)

| Settings | What changes together |
|---|---|
| `read_profile` | Collect backend timing and range diagnostics. Use for attribution on a dedicated connection and repeat without profiling for timings. |
| `reader_shadow` | Explicit session observation of eligible Arrow filtering, scalar work, tile geometry and CTE costs. Needs eligible plans and DEBUG1 for messages. It neither enables join counts nor changes execution. |
| `validation_age_shadow`, `validation_age_stats` | The first starts a study of hypothetical data check windows. The second is read-only backend output. The observer keeps actual checks running, so turn it **off** when measuring skipped validations. |
| `telemetry`, `telemetry_max_rows` | Persist eligible query events. The target triggers periodic pruning. Zero disables pruning, so it can grow without this bound. Turn telemetry off to stop collection. |
| `telemetry_plan_rows`, `telemetry_storage_attempts` | Add row and loop details or scoped storage attempts to captured events. Both require telemetry. Logical GET counters alone cannot establish billable attempts. |
| `scan_stats_sample_rate` | Separately sample eligible scans into table and column statistics. Zero skips, one requests all eligible scans. Read-only transactions and parallel workers cannot record them. |

## Names to retire from scripts

### Block cache upgrade

Before upgrading, replace `lakehouse.cache_enabled` and
`lakehouse.cache_max_bytes` in server configuration, role and database
defaults, connection options and scripts. Keep an explicit
`lakehouse.cache_max_bytes_kb` if present. Otherwise convert the old
settings together.

- With `cache_enabled = off`, use `lakehouse.cache_max_bytes_kb = 0`.
- With the switch on or omitted, copy the old limit unchanged. Both
  names interpret bare integers as kB. If no size was set, the default
  remains 262144 kB (256 MiB).

Remove both retired names and restart after changing the configuration.
The extension uses old settings only to choose a dynamic default on
load. During shared preload, the old size must be in its original
range of 32768 to 4194304 kB. An invalid old size or Boolean falls back
to zero. When the library loads later, any old placeholder gives a
zero fallback. An explicit new setting wins even then. Without any
old settings the normal default applies. The retired names no longer
control reads.

To turn caching back on, set the desired positive limit or use
`RESET lakehouse.cache_max_bytes_kb` if the configured default is positive.
Check `pg_settings` after loading the extension. Review [parameter
grants](#parameter-grants-on-upgrade) for both old names before
combining them. Permission to persist an on/off switch alone would
become permission to persist a size as well.

### Range and memory upgrade

Replace these names before upgrading. Keep each value and any unit
suffix unchanged. Bare numbers still mean kB. Prefix each name with
`lakehouse.`.

- `cross_execution_cache` becomes `range_cache_memory_kb` for private
  Parquet ranges in memory.
- `disk_cache_max_bytes` becomes `range_cache_disk_kb` for private spill.
- `instance_cache_memory` becomes `instance_cache_memory_kb` for shared
  Parquet ranges in memory.
- `memory_total` becomes `memory_total_kb` for all tracked allocations
  when admission is enabled.

Update configuration files, role and database defaults, connection
options and scripts. Remove the retired names and restart. Verify
`setting`, `unit`, `context` and `source` in `pg_settings` after load.
The [reference](02i-settings-reference.md) gives the unchanged defaults,
ranges and setting contexts. [Migrate explicit parameter grants](#parameter-grants-on-upgrade)
separately.

Each old setting can supply a dynamic default once at shared preload.
A valid size carries over. Invalid sizes and legacy placeholders found
at late load give a zero fallback. Explicit new settings take precedence.
The extension reads retired names only at load. Without shared preload
the instance memory limit and tracked total remain internal.

### Parameter grants on upgrade

For all six retired cache and memory names, inspect explicit grants
before replacing the old build. Include any grants already present for
the new names.

```sql
SELECT parname, paracl
FROM pg_catalog.pg_parameter_acl
WHERE parname LIKE 'lakehouse.%'
ORDER BY parname;
```

PostgreSQL keeps `SET` and `ALTER SYSTEM` grants under the original
parameter name. A migrated value does not transfer either privilege.
Review grantees and grant options separately for each replacement.
Revoke obsolete rights and issue only the grants still needed. For
example, a role allowed to adjust private range RAM in its session
needs `SET` on `lakehouse.range_cache_memory_kb`. That role can use
the session setting without `ALTER SYSTEM`. Granting `SET` cannot
turn a startup or reload parameter into a session setting.

Verify the effective rights with `has_parameter_privilege` for
each role and privilege. Test a session change as the intended
role after the extension loads. The block limit already permits
ordinary session changes.

### Other retired settings

Use the four [age names](../../../src/backend/access/lakehouse/READER-AGES.md)
and the [join mode](../08-maintenance.md#43-join-counts).
The previous catalog Boolean duplicated a zero duration.
`validation_max_age` did not name the object being checked.
The old join switches could mask each other. Scripts must use the new
names even if an old server configuration was imported.

For other names, the most common mistakes involve units and scope.

- **Bytes.** The five cache and memory names ending in `_kb` take bare
  numbers in kB. So do `direct_stage_max_size`, `parquet_row_group_size`,
  `target_file_size` and `publish_target_bytes`. Use explicit units,
  such as `'128MB'`. `reuse_max_bytes` takes bytes and
  `parquet_range_gap_bytes` takes a plain integer byte count. The writer
  table options `target_file_size` and `parquet_row_group_size` take bare
  bytes. The publisher's `publish_target_bytes` takes bare kB even in a
  table or foreign server option. Keep explicit sizes when moving values.
- **Names that describe a limit imprecisely.** Read `scan_parallelism`
  as a decoder ceiling, `plan_rows_max` as a raw input rejection limit,
  and `publish_max_lag` as a poll interval. None promises actual worker
  utilization, a bounded plan output or a publication deadline.
- **Modes.** Spell out the five window modes. Legacy Boolean spellings
  select only `off` or `on`. `auto` has a different decision in each
  subsystem. It means demand-driven growth for windows, one-byte
  validation for metadata and cost-based choice for membership.
- **Zero.** It can request automatic CPU sizing, disable cache retention,
  require fresh validation or disable telemetry pruning. Use the relevant
  row above before copying a value across settings.

[Review every Boolean and its possible replacement](#can-a-number-replace-a-switch).

For maintainers, run `python3 -B scripts/test_lakehouse_settings.py`
when changing a registration and compare the live inventory with the
[reference](02i-settings-reference.md). The static check verifies names
and guide coverage. It cannot verify runtime eligibility or prove that
every possible combination has been exercised.

In a fresh superuser connection to a **disposable preloaded cluster**,
run the [session matrix](../../../src/test/lakehouse/fixtures/settings-check.sql)
with `psql -X -v ON_ERROR_STOP=1`. It checks both Boolean values, all
visible enum labels, numeric endpoints and directory alternatives, then
verifies rollback. The fork and stock 19 each exercised 136 values for
63 session settings.
The matrix does not issue reads at the limits. The
[restart fixture](../../../src/test/lakehouse/fixtures/catalog-config-age.py)
runs the matrix on the preloaded fork.

## Can a number replace a switch?

Compare the scope, fallback path, cache contents and authorization.
Zero `catalog_config_ttl_sec` disables retention of configuration and
derived answers in the same backend. Zero `cache_max_bytes_kb` also
evicts the blocks the old switch left in memory. No remaining visible
Boolean has an equivalent zero in this build.

An administrator can set `instance_cache = off` and keep
both private RAM and spill. Zero `range_cache_disk_kb` removes
private spill too. Zero `range_cache_memory_kb` purges both private
tiers. A zero `instance_cache_memory_kb` applies to the whole server
and leaves eligible backends on the instance path without a fallback.
Use `instance_cache_dirs = 'none'` to disable only shared spill.

Likewise, `memory_budget` determines at startup whether the owner
tracks grants. With tracking active, reloading `memory_total_kb = 0`
keeps outstanding grants on the books and prevents new positive grants.
A scan requesting a minimum read window or an eager buffer then fails
with SQLSTATE `53400` (`configuration_limit_exceeded`). A count served
from metadata needs no data window. With `memory_budget = off` no such
grant is required. The owner can resume grants when the limit rises.
Turning off tracking requires a restart.

Cache entries are optional. With no room to retain
ranges the reader can fetch them from the authorized source and release
them after use. The working buffers for those reads still need credit
when admission is on.

| Switches checked | Why a numeric setting cannot replace them |
|---|---|
| `instance_cache` | Selects shared or private ownership per session. Capacity settings change what each owner can retain. [Attachment](../../../src/backend/access/lakehouse/instance_cache.c) |
| `memory_budget` | Off disables admission. A zero total can refuse reads. A zero execution reserve still enforces the total cap. [Ledger](21a-instance-ranges.md#memory-budget--2026-12-15) |
| `telemetry`, `telemetry_plan_rows`, `telemetry_storage_attempts` | Zero row target stops pruning and can leave growth unbounded. Zero scan sampling affects separate statistics. The optional event fields can be selected independently. |
| `publisher_enabled` | A zero cycle interval still polls. Disabling a publication threshold with -1 removes one trigger. Even an empty database on stock can allow a dynamic start from the caller. [Startup checks](../../../src/backend/access/lakehouse/publisher.c) |
| `read_coalescing`, `parallel_small_ranges` | A zero gap still permits joining adjacent ranges. A zero coverage threshold favors expansion. Small-range overlap can fetch disjoint windows independently of the prefetch width, whose minimum is one. [Selection](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet/coalescing.rs) |
| `skip_file_head`, `range_validation_prefix`, `transport_pool` | These choose where to get lengths, how many bytes a probe requests and whether to reuse connections. A zero validation TTL requests fresh probes. It selects none of these policies. |
| `validation_age_shadow`, `reader_shadow`, `read_profile` | A study, a plan or batch diagnostic, and timing each add separate work. Zero sampling or a zero TTL cannot select these observers. |
| `join_count_capture`, `join_count_session` | Collecting during reads and retaining after commit are independent decisions. The mode chooses how to use evidence. Capture without retention and explicit refresh with retention are both valid. |
| `metadata_aggregates` | The proof is complete or absent. No amount stands for a bound that may be wider than its values. |
| `top_n_pruning` | The cutoff is the worst of the n best rows already passed to the Sort: a key, or NULL with NULLS FIRST. Its limit of 10,000 kept keys bounds memory at 80 kB. |
| `membership_reduction` | Two rows with different values decide a key wherever they are, so each batch is reduced alone, in every process that reads. Nothing is remembered between batches, files or passes. |
| `rowgroup_pruning`, `join_key_pruning` | Static and hash-build pruning use different evidence. A zero byte gap or zero worker request changes neither proof. |
| `agg_pullup`, `cte_pivot`, `cte_predicate_pushdown`, `cte_stats_hook`, `group_estimates`, `nestloop_guard` | Distinct plan transformations and estimates. Zero memo capacity or zero sampling changes available statistics work, without disabling those planner decisions. |
| `managed_rls_read_hints` | This opt-in accepts observable access patterns. A byte threshold cannot authorize that disclosure. |
| `managed_rls`, `managed_v3_tombstone` | These gate table eligibility and visibility or mutation. No byte, time or concurrency setting conveys that permission. |

Other numeric controls already have a complete zero behavior. No separate
enable switch is needed for helpers, scan sampling, statistics memo
capacity, direct append buffering, retry count or any of the four TTLs.
Zero scan parallelism is the exception to watch when tuning concurrency.
It requests automatic sizing. One requests serial execution.

## Relative settings and absolute limits

The first four rows cover fractions, basis points and a multiplier.
PostgreSQL stores the absolute row guard as a real number too.
The shared disk setting accepts either a size or a percentage.

| Setting | Default and range | How the absolute limit applies |
|---|---|---|
| `memory_execution_reserve` | 0.25, from 0 to 0.9 | With `memory_budget` on, multiply `memory_total_kb` by 1024 and then by this fraction. Round down to whole bytes. Subtract that reserve from the total to get the ceiling for new tracked retention. Individual cache limits can bind first. Zero leaves the total in force. |
| `scan_stats_sample_rate` | 0, from 0 to 1 | At 0.1 each eligible scan has a 10% chance of selection. The transaction can buffer at most 1000 scan records and 1000 column rows in total. Even at 1, a scan whose fields do not fit is skipped. `analyze_budget_mb` targets data sampled during ANALYZE. `telemetry_max_rows` controls pruning of a separate event log. |
| `parquet_whole_group_threshold_bps` | 10000, from 0 to 10000 | `parquet_range_gap_bytes` can merge neighboring ranges first. If several windows remain, required bytes must strictly exceed the chosen share of the compressed span. Whole-group expansion still respects the range ceiling and 64 KiB extra-byte limit. At 8000, exactly 80% fails. At 10000 expansion is off. |
| `plan_rows_scale` | 1, from 0.0001 to 1000000 | Multiply a snapshot count only after it passes `plan_rows_max`. With a maximum of 1000, a count of 900 and scale 2 yield an estimate of 1800. |
| `plan_rows_max` | 1e12, from 1 to 1e15 | Absolute guard on the raw count. With the same maximum of 1000, a count of 1100 is rejected even at scale 0.5. The planner keeps its fallback estimate. |
| `instance_cache_dirs` | Empty for automatic sizing, or a list of mounts, or `none` | Each `dir:limit` chooses one size or 1–100% of total volume. On 1 TiB, `:10%` means about 102.4 GiB and `:32GiB` means 32 GiB. The [automatic rule](21a-instance-ranges.md#disk-tier-on-mounts--2026-12-15) caps this example at 32 GiB. A bare directory takes the whole volume as ceiling. Free-space and inode checks still apply. |

For example, a tracked total of 8 GiB and a reserve of 0.25 leave
6 GiB for tracked retention across holders. A 512 MiB instance cache
still has its own 512 MiB limit. Raising it to 7 GiB cannot make the
ledger admit 7 GiB of retained data. Lowering the total leaves existing
grants in place until released. Parquet descriptors have a separate
ceiling inside the block limit. Only actual descriptor charges reduce
room for blocks. Stored Iceberg metadata uses `reuse_max_bytes` instead.

PostgreSQL separately multiplies
`work_mem` by `hash_mem_multiplier` for hash operations.
