# 02i: every setting of the extension

*(2026-12-30 UTC)* The 79 settings visible on a Linux fork that preloads the library
(`shared_preload_libraries`), with their defaults and limits, as `pg_settings`
reports them. One more, `debug_publish_batch_files`, is for tests only and is
hidden from that view. What a setting is for, and
what it costs, is in the owning spec; the ones most often changed are in
[02 §5](../02-sql-surface.md#5-gucs). Every name below carries the prefix
`lakehouse.`.

**[Choose settings by task and check interactions](02j-settings-guide.md).**
See which controls override others, what zero means, and what to measure.

**Block cache upgrade.** Before upgrading, replace `cache_enabled` and
`cache_max_bytes` with `cache_max_bytes_kb`. An explicit new value takes
precedence. At shared preload, an enabled or omitted switch carries
over the valid old limit (32768 to 4194304 kB, default 262144).
Off, invalid values and late-loaded legacy placeholders yield a zero
fallback. The old names are retired. Restart after migrating configuration.
[Migration instructions](02j-settings-guide.md#block-cache-upgrade)

**Range and memory upgrade.** The [four renamed limits](02j-settings-guide.md#range-and-memory-upgrade)
still take bare kB. Private range limits apply per backend. The
instance limit applies at startup and the tracked total on reload
when the library is preloaded on Linux. Explicit current values take
precedence over any fallback. For both upgrades, [review grants on the
old and new names](02j-settings-guide.md#parameter-grants-on-upgrade).
Explicit parameter privileges stay with the name.

For the four cache ages, the old millisecond setting and the 600-second
analytics profile, see [reader ages](../../../src/backend/access/lakehouse/READER-AGES.md).

**Who may set it** is PostgreSQL's own word: `user` any session, `superuser` a
superuser or a role granted `SET` on it, `sighup` the server's configuration on
reload, `postmaster` the server's configuration at start, `internal` nobody.

**In the stock package** (`anvai_lake_fdw`) on PostgreSQL 19,
77 settings are visible in a server that preloads the library. Only the fork provides `managed_rls` and `managed_rls_read_hints`. Four
shared settings have different defaults. `cte_pivot`,
`cte_predicate_pushdown` and `cte_stats_hook` are off there.
`publish_database` is empty: no publisher starts until it names a database and
the server restarts ([06n](06n-pg-compat.md#managed-tables-on-postgresql-19)).

The packages for 17 and 18 contain only the reader. They also lack
both row security settings and omit 15 settings available on stock 19.
These are
`cte_stats_hook`, `managed_v3_tombstone`,
`publish_database`, `publish_max_delay`, `publish_max_lag`,
`publish_target_bytes`, `publisher_enabled`, `scan_helper_server_limit`,
`scan_helpers`, `scan_stats_sample_rate`, `telemetry`, `telemetry_max_rows`,
`telemetry_plan_rows`, `telemetry_storage_attempts` and `write_mode`.

**On PostgreSQL 18** the package has 56 settings. `catalog_table_ttl_sec`, `nestloop_guard`,
`join_count_capture`, `join_count_mode`, `join_count_session`
and `reader_shadow` are absent. **On 17** it has 52.
`cte_pivot`, `cte_predicate_pushdown`,
`group_estimates` and `grouped_membership` are not defined either.
`metadata_validation_ttl_sec` and `parquet_validation_ttl_sec` exist on both, and no
check is skipped there
([06n](06n-pg-compat.md)).

**Without preloading**, in a session that ran `LOAD`, `publish_database` and
`publisher_enabled` are not defined, and seven settings keep their default for
good, which `pg_settings` shows as `internal`: `file_open_server_limit`,
`instance_cache_dirs`, `instance_cache_memory_kb`, `memory_budget`,
`memory_execution_reserve`, `memory_total_kb` and `scan_helper_server_limit`.

| Setting | Default | Values | Who may set it | What it does |
|---|---|---|---|---|
| `agg_pullup` | on | on, off | user | Enable eligible correlated aggregate and count-existence rewrites. |
| `analyze_budget_mb` | 64 | 1 to 1048576 | user | Target data size in MiB for sampling a lakehouse foreign table. |
| `cache_max_bytes_kb` | 256 MB | 0 to 4194304 kB | user | Per-backend block cache limit. Zero evicts blocks and bypasses block reads, validated ranges and automatic metadata reuse. |
| `catalog_concurrency` | 8 | 1 to 32 | user | Maximum table lookups one statement has in flight at once. |
| `catalog_config_ttl_sec` | 600 s | 0 to 600 s | user | Maximum time to reuse a REST catalog configuration across statements. |
| `catalog_table_ttl_sec` | 300 s | 0 to 600 s | user | Maximum time a backend uses a table's catalog answer across statements. |
| `commit_retries` | 3 | 0 to 20 | user | commitTable attempts after the first for an Iceberg append commit when the catalog reports a requirement conflict. Not used for an append to a managed table with a published base. |
| `cte_pivot` | on | on, off | user | Fold per-reference discriminator quals of a multiply-referenced CTE into conditional aggregation (spec 19 §5 entry 3). |
| `cte_predicate_pushdown` | on | on, off | user | Push disjunctive single-column predicates shared across all references into a multiply-referenced CTE (spec 02). |
| `cte_stats_hook` | on | on, off | user | Synthesize planner statistics for multiply-referenced CTE discriminator and group-key columns (planning input only — changes cost estimates, never rows). |
| `decode_batch_rows` | 1024 | 1024 to 131072 | superuser | Target rows in a Parquet decode batch for new scans. |
| `direct_stage_max_size` | 256 MB | 0 to 1048576 kB | user | Memory a direct append may stage in the transaction before streaming rows into the writer. |
| `file_open_concurrency` | 1 | 1 to 32 | user | Request concurrent Parquet file opens on continued demand in a scoped Iceberg scan. |
| `file_open_server_limit` | 4 | 1 to 1024 | postmaster | Maximum simultaneous Iceberg data-file opens across this PostgreSQL instance. |
| `group_estimates` | off | on, off | user | Collect and use paired integer statistics for grouped distinct counts. |
| `grouped_membership` | auto | off, auto, force | user | Group integer self-joins used only for positive key membership on eligible lakehouse tables. |
| `instance_cache` | on | on, off | superuser | Share validated Parquet ranges across this PostgreSQL instance on Linux. |
| `instance_cache_dirs` | (empty) | text | superuser | Disk directories for the instance's Parquet range cache. |
| `instance_cache_memory_kb` | 512 MB | 0 to 1073741824 kB | postmaster | Memory budget for the instance's Parquet range cache. |
| `join_count_capture` | off | on, off | superuser | Collect join counts during complete serial foreign scans. |
| `join_count_mode` | off | off, shadow, estimate | superuser | Observe or size eligible integer joins before grouping. |
| `join_count_session` | off | on, off | superuser | Keep a committed join count pair for later transactions in this backend. |
| `join_key_pruning` | on | on, off | superuser | Use completed hash build keys or their range to skip files and row groups of an Iceberg probe scan. |
| `managed_rls` | off | on, off | sighup | Fork only. Permit [capture-bound scans under row security](03c-managed-rls.md) on tables that also opt in. |
| `managed_rls_read_hints` | off | on, off | sighup | Fork only. Allow [protected v2 projection and pruning](03c-managed-rls.md#typed-scan-hints) after admission. May reveal selectivity through requests. |
| `managed_v3_tombstone` | off | on, off | superuser | Permit one local tombstone at a certified managed v3 anchor. |
| `manifest_validation_concurrency` | 1 | 1 to 8 | user | Maximum simultaneous retained manifest checks per interruptible auto_prefix scan. |
| `membership_reduction` | off | on, off | user | Leave out rows that GROUP BY key HAVING count(DISTINCT value) > 1 over one table does not need. |
| `memory_budget` | off | on, off | postmaster | Enable the tracked lakehouse memory budget. |
| `memory_execution_reserve` | 0.25 | 0 to 0.9 | sighup | Share of lakehouse.memory_total_kb that retention may never take. |
| `memory_total_kb` | 0 kB | 0 to 2147483647 kB | sighup | Cap for tracked memory. With admission enabled zero refuses new positive grants. |
| `metadata_aggregates` | off | on, off | user | Answer min and max of integers and count(column) over a whole foreign table from its file statistics, where every file proves them. |
| `metadata_validation_ttl_sec` | 300 s | 0 to 600 s | user | Maximum age of an eligible stored metadata check. |
| `nestloop_guard` | on | on, off | user | Avoid unmaterialized Nested Loop rescans over remote lakehouse inner inputs when safer join strategies exist. |
| `parallel_small_ranges` | off | on, off | user | Overlap bounded small Parquet ranges requested for one batch. |
| `parquet_compression` | zstd | zstd, snappy, uncompressed | user | Compression codec for Parquet data. |
| `parquet_metadata_cache` | off | off, shadow, footer, full | superuser | Retain backend-local Parquet descriptors after ordinary acquisition. |
| `parquet_range_gap_bytes` | 16384 | 0 to 65536 | superuser | Maximum extra bytes between demanded Parquet ranges in a continued row group. |
| `parquet_row_group_rows` | 262144 | 1 to 1048576 | user | Maximum rows in one Parquet row group. |
| `parquet_row_group_size` | 32 MB | 1 to 131072 kB | user | Uncompressed byte budget of one Parquet row group. |
| `parquet_validation_ttl_sec` | 0 s | 0 to 600 s | superuser | How long a check of a cached Parquet data file, by any process of this server, stands for a new one, in seconds ([spec 23](../23-reader-reuse.md#checks-of-data-files-that-count-for-a-while--2026-12-27)). |
| `parquet_whole_group_threshold_bps` | 10000 | 0 to 10000 | superuser | Allow whole row-group reads above this compressed-byte coverage in basis points. |
| `plan_rows_max` | 1e+12 | 1 to 1e+15 | superuser | Reject raw snapshot row counts above this limit before scaling. |
| `plan_rows_mode` | default | default, metadata | superuser | Foreign-table row estimates when dynamic statistics are inactive (lakehouse.stats_source = recorded, or before the planner hook loads): "default" uses local statistics, "metadata" enables operator remote estimates. |
| `plan_rows_scale` | 1 | 0.0001 to 1e+06 | superuser | Multiplier applied to metadata-derived row estimates (per-profile L1 calibration, spec 19 §6.5). |
| `publish_database` | postgres | text | postmaster | Database the publisher worker connects to. |
| `publish_max_delay` | 3600 s | -1 or 5 to 2592000 s | sighup | Longest a committed staged segment waits before the publisher takes its table. |
| `publish_max_lag` | 30 s | 0 to 2147483 s | superuser | Fallback scan interval of the staged-delta publisher. |
| `publish_target_bytes` | 128 MB | -1 or 1024 to 4194304 kB | sighup | Unpublished payload size at which the publisher takes a table before its age deadline. |
| `publisher_enabled` | on | on, off | postmaster | Run the staged-delta publisher background worker (spec 15 §4). |
| `range_cache_disk_kb` | 4096 MB | 0 to 4194304 kB | superuser | Private Parquet spill per backend on Linux. Zero closes the spool and bypasses shared ranges. |
| `range_cache_memory_kb` | 64 MB | 0 to 4194304 kB | superuser | Private memory for validated Parquet ranges. Zero purges private ranges and bypasses shared ranges. |
| `range_prefetch_concurrency` | 4 | 1 to 16 | user | Maximum concurrent bounded Parquet range-window requests per open file after continuation. |
| `range_validation_prefix` | off | on, off | superuser | Use a 2 KiB conditional range to validate cached Parquet data on larger objects. |
| `read_coalescing` | on | on, off | user | Coalesce adjacent Parquet ranges for eligible FDW batches. |
| `read_profile` | off | on, off | superuser | Collect backend-local timing and Parquet range diagnostics. |
| `read_window_growth` | budgeted | off, on, auto, budgeted, bulk | user | Choose bounded Parquet read windows. Bulk favors full scans and can read ahead on the first file. |
| `reader_shadow` | off | on, off | superuser | Explicit session only. [Observe Arrow scans and grouped membership costs](../../../src/backend/access/lakehouse/README.md#observe-reader-candidates). |
| `reuse_max_bytes` | 64 MB | 0 to 2147483647 B | user | Per-backend byte cap for retained metadata in enabled modes. Evicts least recently used entries first. |
| `reuse_metadata` | auto | off, validate, auto, auto_prefix | user | Choose automatic S3 metadata validation, explicit conditional validation, or off. |
| `reuse_scope` | statement | off, statement | user | What a statement's scans may share when reading: "off" shares only where the catalog says each table is, so that every scan of a table reads one snapshot; "statement" also shares the metadata and one storage handle. |
| `rowgroup_pruning` | on | on, off | user | Enable predicate-based file and row-group pruning and eligible projection paths on certified managed cuts. Rows are rechecked locally. |
| `scan_helper_server_limit` | twice detected CPUs | 1 to 2147483647 | postmaster | Maximum simultaneous lakehouse CPU helpers across this instance. |
| `scan_helpers` | 0 | 0 to 1024 | user | Requested CPU helpers per experimental lakehouse scan. |
| `scan_parallelism` | 4 | 0 to 1025 | user | Maximum lakehouse scan decoders: the leader with its workers, or helpers alone. |
| `scan_stats_sample_rate` | 0 | 0 to 1 | superuser | Probability of selecting an eligible scan for statistics, subject to transaction limits. |
| `skip_file_head` | on | on, off | user | Open Parquet data and deletion-vector files at the length the manifest declares, without a HEAD (spec 23 §5). A length that differs is an error. |
| `stats_memo_tables` | 64 | 0 to 65536 | user | Tables whose planner statistics this backend keeps. |
| `stats_source` | dynamic | recorded, dynamic | user | Planner statistics of lakehouse foreign and managed tables. |
| `target_file_size` | 128 MB | 32768 to 4194304 kB | user | Target size of one written data file. |
| `telemetry` | off | on, off | superuser | Capture per-statement lakehouse query telemetry into lakehouse.query_stats. |
| `telemetry_max_rows` | 100000 | 0 to 2147483647 | superuser | Row target for periodic pruning of lakehouse.query_stats (0 disables pruning). |
| `telemetry_plan_rows` | off | on, off | superuser | Include estimated and actual rows and loops for joins and foreign scans. |
| `telemetry_storage_attempts` | off | on, off | superuser | Include scoped S3 HTTP attempts in lakehouse query telemetry. |
| `top_n_pruning` | off | on, off | user | Skip files, row groups and rows that cannot reach the result of ORDER BY key LIMIT n over one table. The key is an integer or date column in its own order, up or down. |
| `transport_pool` | off | on, off | user | Reuse direct S3 connections for scoped object reads. |
| `validation_age_shadow` | off | on, off | superuser | Observe fixed 300- and 600-second Parquet validation windows in this backend. |
| `validation_age_stats` | (empty) | text | internal | Backend-local counters for the active validation age study. |
| `write_mode` | cow | cow, staged | user | Managed write mode: cow (copy-on-write, default) or staged (deferred publish, spec 15). A table's option of the same name, and then its row of `lakehouse.managed_tables` (extension 0.13), win over it (spec 15 §3.7). |

[Join count observation][js] requires an explicit session SET or SET LOCAL
of `join_count_mode = shadow`. Only `estimate` can change planner rows.
See the same section for migration from the two previous switches.

[js]: ../08-maintenance.md#43-join-counts

## Start with the observed symptom

For the preloaded fork, choose one row before adjusting individual limits.
Use [the sweep checks](../../../scripts/perf/README.md#re-baseline-sweep-with-both-ledgers)
to verify the effective values when a connection opens.

| Observation | Start here | Check before changing anything else |
|---|---|---|
| Many small GETs on repeat reads | `parquet_validation_ttl_sec` | Zero asks again on each eligible file open and can still reuse the bytes. A positive age up to 600 seconds can delay noticing a deletion or revoked access. A server value is a default. A role with a parameter SET grant can raise it to the maximum. |
| Repeated REST configuration requests | `catalog_config_ttl_sec` | Set one lifetime from 0 to 600 s. Zero also prevents reuse of catalog table answers. A configuration that vends storage credentials is ineligible. |
| Repeated metadata traffic | `reuse_metadata`, then `metadata_validation_ttl_sec` | Off bypasses retained metadata. A zero age keeps validation fresh. Catalog pointer freshness is separate. [Spec 23](../23-reader-reuse.md) lists the eligibility rules. |
| Too few active readers | `scan_parallelism` | Four includes the leader. Zero leaves one CPU free and allows planner sizing. Check the worker pool, per-Gather source, relation size and workers actually launched. Helpers serve eligible serial plans. |
| Temp files | PostgreSQL `work_mem` and `temp_file_limit` | Check sort and hash nodes. For staged scans, `work_mem` caps the per-scan Arrow prefix. Tracked scans grow on demand within shared retention credit. Only overflow uses the temporary store. More instance cache does not fund a sort. |
| Evicted Parquet ranges | `instance_cache_memory_kb` and `instance_cache_dirs` | Inspect owner charges and disk hits. `range_cache_memory_kb` and `range_cache_disk_kb` size the private tier. Zero for either also bypasses the shared range cache. |
| Admission failures | `memory_budget`, `memory_total_kb`, `memory_execution_reserve` | With admission enabled, retention cannot take the execution reserve. Execution may borrow unused capacity. Verify the live limits and debt in [the owner's ledger](21a-instance-ranges.md#memory-budget--2026-12-15). A container limit alone does not enable this policy. |
| Excess speculative I/O | `read_window_growth` | Budgeted is the ordinary read mode. It does not enable memory admission. Compare full consumption and early stop before switching to bulk. |

## PostgreSQL settings a lakehouse query depends on

Defaults and limits are PostgreSQL's own.

| Setting | Default | Limits | Who may set it | Why it matters here |
|---|---|---|---|---|
| `work_mem` | 4 MB | 64 kB to 2147483647 kB | user | Memory of each sort, and with `hash_mem_multiplier` of each hash, in every process that runs one. A join or aggregate over a large scan spills to disk below what it needs |
| `hash_mem_multiplier` | 2 | 1 to 1000 | user | Multiplies `work_mem` for hash joins and hash aggregates |
| `max_parallel_workers_per_gather` | 2 | 0 to 1024 | user | The lakehouse partial scan applies an explicit limit even when it equals the built-in default. With an implicit default it uses the scan participant and parallel worker limits. |
| `min_parallel_table_scan_size` | 8 MB | 0 to 715827882 blocks | user | PostgreSQL uses a minimum of one page for sizing, then adds a worker at each tripling. Zero can raise requested width. Costs and available workers still matter. |
| `max_parallel_workers` | 8 | 0 to 1024 | user | Parallel workers of the whole server at once |
| `max_worker_processes` | 8 | 0 to 262143 | postmaster | Background processes of the server, parallel workers included |
| `plan_cache_mode` | auto | auto, force_generic_plan, force_custom_plan | user | A generic plan is made once: its later runs take no answer from a planning cycle |
| `shared_preload_libraries` | (empty) | text | postmaster | Load the extension here for the settings above marked `postmaster`, and for `instance_cache_dirs`, `memory_execution_reserve` and `memory_total_kb` |

## Refreshing this page

Run this on a preloaded fork with `psql -XqAt`. Compare the first four
columns with the reference and review the descriptions before updating.
The helper default depends on the server CPU count. The publisher check
hooks reject values between -1 and their positive minima. Both details
are explicit below because a single boot value or min/max pair hides them.
Run `python3 -B scripts/test_lakehouse_settings.py` to check coverage.

```sql
SELECT format('| `%s` | %s | %s | %s | %s |',
              substr(name, 11),
              CASE WHEN name = 'lakehouse.scan_helper_server_limit' THEN 'twice detected CPUs'
                   WHEN boot_val = '' OR boot_val IS NULL THEN '(empty)'
                   WHEN unit IN ('B', 'kB', '8kB', 'MB') AND boot_val <> '0'
                       THEN pg_size_pretty(boot_val::bigint * pg_size_bytes(CASE WHEN unit ~ '^\d' THEN unit ELSE '1' || unit END))
                   WHEN unit IS NOT NULL THEN boot_val || ' ' || unit
                   ELSE boot_val END,
              CASE WHEN name = 'lakehouse.publish_max_delay' THEN '-1 or 5 to ' || max_val || ' s'
                   WHEN name = 'lakehouse.publish_target_bytes' THEN '-1 or 1024 to ' || max_val || ' kB'
                   WHEN vartype = 'enum' THEN array_to_string(enumvals, ', ')
                   WHEN vartype = 'bool' THEN 'on, off'
                   WHEN min_val IS NULL THEN 'text'
                   ELSE min_val || ' to ' || max_val || coalesce(' ' || unit, '') END,
              context, replace(short_desc, '|', '\|'))
  FROM pg_settings WHERE name LIKE 'lakehouse.%' ORDER BY name COLLATE "C";
```
