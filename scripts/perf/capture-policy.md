# Enable Lakehouse capture for diagnostics

**Both collectors default to off on the managed fork.** Leave them off for
the ordinary read path. Enable only the data you need for a bounded
diagnostic window. Stock PG19 uses EXPLAIN for plan diagnostics.

| What you want | Enable in this session | Default | Destination |
|---|---|---|---|
| Query events and reader activity | `SET lakehouse.telemetry = on;` | `off` | `lakehouse.query_stats` |
| A sample of eligible scans | `SET lakehouse.scan_stats_sample_rate = 0.01;` | `0` | `lakehouse.table_stats` and `lakehouse.column_stats` |
| Every eligible scan within transaction limits | `SET lakehouse.scan_stats_sample_rate = 1;` | `0` | Same two scan tables |

> **Enabling capture adds writes to reads.** A single eligible scan of a
> 200-field schema can insert 201 statistics rows, even when the query
> selects one column. Those heap and index writes generate WAL, can
> increase commit latency and create vacuum work. Scan history has no
> automatic expiry. Set a retention policy before leaving capture on.

## First check the installed build

Connect to a database with the extension installed. Use a superuser or a
role with the relevant SET privileges. Load the module in this backend
and check the registered settings.

```sql
SELECT lakehouse.version();
SELECT name, setting, boot_val, reset_val, source, context, pending_restart
FROM pg_settings
WHERE name IN ('lakehouse.scan_stats_sample_rate', 'lakehouse.telemetry')
ORDER BY name;
```

Expect **two rows** with `context = 'superuser'`. On the updated build
`boot_val` is `0` for scan sampling and `off` for query events. Check
`setting` and `source` for overrides. Existing explicit settings survive
an upgrade. Older builds may collect automatically and lack the scan
control. A successful SET or SHOW of a dotted parameter alone can reflect
a placeholder. If the control is missing, deploy the updated module and
restart servers that preload it. Reconnect and verify before measuring.

In `src/backend/access/lakehouse/telemetry.c`, `lakehouse_telemetry_guc_init`
registers the query telemetry setting and `lakehouse_telemetry_exec_start`
checks it before capture. In `src/backend/access/lakehouse/scan_stats.c`,
`lakehouse_scan_stats_guc_init` registers the scan sampling setting and
`lakehouse_scan_stats_record` checks it before buffering. At their defaults,
the two settings leave both capture paths off.

## Recommended first run

Use an ordinary writable transaction for one diagnostic query. Run the
statements on the same connection. Omit either SET to leave that
collector at the connection's current setting.

```sql
BEGIN;
SET LOCAL lakehouse.telemetry = on;
SET LOCAL lakehouse.scan_stats_sample_rate = 1;
SHOW lakehouse.telemetry;
SHOW lakehouse.scan_stats_sample_rate;
-- Run your Iceberg SELECT here.
COMMIT;
```

Check the private tables **after commit** as their owner or a superuser.
The following example uses psql. Replace the relation name with your own
foreign table. The timestamp narrows the search to the diagnostic window.
Other sessions can contribute rows during that window.

```sql
SELECT captured_at, queryid, foreign_scans, total_ms
FROM lakehouse.query_stats
WHERE userid = current_user::regrole::oid
  AND captured_at >= now() - interval '5 minutes'
ORDER BY captured_at DESC LIMIT 5;

SELECT captured_at, snapshot_id, row_count, files_pruned, scan_tasks
FROM lakehouse.table_stats
WHERE relid = 'analytics.events'::regclass
ORDER BY captured_at DESC LIMIT 5;

SELECT captured_at, field_name, metrics_covered, tier
FROM lakehouse.column_stats
WHERE relid = 'analytics.events'::regclass
ORDER BY captured_at DESC LIMIT 10;
```

For queries run under another role, filter by that role's OID. Use
`SET LOCAL lakehouse.telemetry_plan_rows = on` for serial plan details or
`SET LOCAL lakehouse.telemetry_storage_attempts = on` for storage attempts.
Both options require query telemetry. Neither enables scan sampling.

## Choose a longer scope only when needed

The following examples enable query events and sample about one in 100
eligible scans. Use 1 for full scan capture during a short investigation.
Record previous values and their sources first.

### Current session

```sql
SET lakehouse.telemetry = on;
SET lakehouse.scan_stats_sample_rate = 0.01;
```

To force both off immediately in this session, run the following.

```sql
SET lakehouse.telemetry = off;
SET lakehouse.scan_stats_sample_rate = 0;
```

To restore inherited defaults, use `RESET lakehouse.telemetry` and
`RESET lakehouse.scan_stats_sample_rate`. Those defaults may themselves
enable capture. Prefer SET LOCAL with connection pools. Otherwise reset
overrides before returning the connection to the pool.

### One login in a database

Replace `report_reader` and `analytics` with your login and database.

```sql
ALTER ROLE report_reader IN DATABASE analytics SET lakehouse.telemetry = on;
ALTER ROLE report_reader IN DATABASE analytics SET lakehouse.scan_stats_sample_rate = 0.01;
```

### All logins in a database

```sql
ALTER DATABASE analytics SET lakehouse.telemetry = on;
ALTER DATABASE analytics SET lakehouse.scan_stats_sample_rate = 0.01;
```

Reconnect or recycle pooled sessions to pick up login defaults. SET ROLE
does not reapply them. To force off, use the same scope with `off` and
`0`. To remove the overrides, use the same scope with `RESET lakehouse.telemetry`
and `RESET lakehouse.scan_stats_sample_rate`.

### Cluster defaults

This scope affects every database where the module runs. As an administrator,
run each statement separately with autocommit enabled. These changes are
independent and take effect on reload.

```sql
ALTER SYSTEM SET lakehouse.telemetry = on;
ALTER SYSTEM SET lakehouse.scan_stats_sample_rate = 0.01;
SELECT pg_reload_conf();
```

To disable both cluster defaults explicitly, run the following.

```sql
ALTER SYSTEM SET lakehouse.telemetry = off;
ALTER SYSTEM SET lakehouse.scan_stats_sample_rate = 0;
SELECT pg_reload_conf();
```

Changes to these registered settings need a reload. Database, role and
session overrides can take precedence. A successful reload request alone
cannot confirm the effective values. Verify in the workload connection.
To remove ALTER SYSTEM overrides, reset both parameters at that scope and
reload. Restore earlier explicit values if applicable.

### Delegate control to a trusted role

An administrator can grant SET on either parameter independently. This
allows **both disabling and enabling** capture, including full sampling.
It grants no access to private statistics. Prefer administrator-set role
defaults if users should have no choice over capture.

```sql
GRANT SET ON PARAMETER lakehouse.scan_stats_sample_rate, lakehouse.telemetry TO bench_runner;
```

Remove the grant after use and reset existing overrides or reconnect.

```sql
REVOKE SET ON PARAMETER lakehouse.scan_stats_sample_rate, lakehouse.telemetry FROM bench_runner;
```

## Interpret missing rows and control growth

- **Scope.** Query events cover eligible top-level foreign and managed
  reads. Scan samples cover eligible foreign scan executors at teardown.
  Read-only transactions, parallel scan nodes, metadata counts and plain
  EXPLAIN produce no scan samples. A serial node in a parallel plan can
  qualify. Sampling is per executor. A rate of 0.01 gives no guarantee that
  a particular query will appear.
- **Meaning.** Counts describe planned files after pruning. Deletes,
  limits and rescans can change visible rows. Use `value_count_upper` as
  an upper bound on distinct values in those files only when
  `metrics_covered` is true. Otherwise even zero can mean missing data.
  Keep these observations separate from full-snapshot
  planner statistics. Disabling capture leaves planning and pruning enabled.
- **Completeness.** A transaction buffers up to 1,000 scan rows and 1,000
  field rows. A scan that exceeds either remaining budget is skipped in
  full. DEBUG1 reports capacity drops at pre-commit. Only extension 1.23
  supports table-only samples. A missing column destination on later
  versions can cause sample loss.
- **Transaction behavior.** Commit or rollback restores SET LOCAL values.
  A top-level rollback discards buffered samples. Completed observations
  survive rollback to a savepoint. Disabling a collector at commit discards
  its pending batch. Conflicting destination locks and write errors can
  drop a batch. Query cancellation still propagates. These records are
  unsuitable for audit or exact usage accounting.
- **Retention.** Disabling capture preserves prior rows. A separate
  maintenance session can run [bounded scan cleanup](prune_scan_stats.sql)
  on extension 1.24 or later. For example, run
  `psql -X -d analytics -v keep_days=14 -v batch_rows=5000 -f scripts/perf/prune_scan_stats.sql`
  as the owner. This deletes up to 5,000 expired rows per table per run,
  skips locked rows and can require repeated runs. Monitor backlog, WAL
  and vacuum progress. The query-event pruning target defaults to 100,000
  rows and can be exceeded. Setting `lakehouse.telemetry_max_rows = 0`
  disables automatic query-event pruning while leaving capture unchanged.
