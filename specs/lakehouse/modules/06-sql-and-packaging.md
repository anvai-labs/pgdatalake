# Anvai Lake SQL integration and stock package

Implement the [artifact and capability handshake](06a-release-contract.md) and [SQL receipt semantics](03a-client-receipts.md) on the appropriate build flavor.

**Read** [shared contracts](00-integration-contracts.md) and [packaging direction](../17-anvai-lake-product.md#2-how-much-of-postgresql-is-forked). **Own** `fdw.c`, `fdw_plan.c`, `fdw_exec.c`, `lakehouse_sql.c`, and package/build orchestration. The ledger owner defines its SQL tables. Any extension version or installed SQL change goes through the shared integration change. Reader and catalog modules own the underlying native behavior.

## Stock PG19 source-build preview

The [PGXS package](../../../src/backend/access/lakehouse/stock/README.md) builds the shared FDW C sources and Rust core against installed PostgreSQL 19 headers (2026-12-24: or PostgreSQL 18 or 17, with [features omitted](06n-pg-compat.md)). SQL extension version `1.2-fdw` includes [owner inventory and health](08-file-inventory.md). It accepts the foreign table's `snapshot_id` option. Eligible scans can run in parallel. The leader shares the pinned scan plan with workers, including the case where the table has no snapshot. The [parallel scan fixture](../../../src/test/lakehouse/fixtures/fdw-parallel-check.py) compares worker results with a serial scan and checks catalog requests. The managed distribution retains its native query-level syntax and upgrade graph.

The [stock smoke](../../../src/test/lakehouse/fixtures/stock-fdw-check.py) uses an unmodified 19.0 server, an external Trino write and a real v2 position delete. It checks the original and restored databases against Trino at both exact snapshot IDs, a generic prepared current-state query across the external commit, and rejection of foreign INSERT, UPDATE and DELETE. This is source-build and correctness evidence for the local REST/S3-compatible profile. Signed binary distribution, an upgrade from a released stock predecessor, permission/tenant scope and additional real cloud profiles require separate receipts.

The optional [grouped CTE pivot](../19-query-shape-taxonomy-and-cost-model.md#5-remedy-registry-l1)
uses the shared PostgreSQL planner implementation. Stock PG19 requires
`lakehouse.cte_pivot=on` and a loaded FDW library before planning. The CTE
must directly reference a foreign table served by the extension's handler.
The stock adapter declines CTEs that also name a different foreign handler
or scan parents that could expand into partitions or inheritance children.
This policy applies at planning time. Discard cached plans in each affected
session after renaming the handler or changing its extension membership.
The [stock pivot check](../../../src/test/lakehouse/fixtures/stock-pivot-check.py)
uses loopback REST and object fixtures with pinned Iceberg v2 tables and
position deletes. The existing SQL installation and upgrade graph apply.

## Implementation

1. Prototype a read-only FDW package on a declared unpatched PostgreSQL version. Split build dependencies from the custom TableAM and parser. Use table options for exact snapshot pinning and documented attach/import UX using the existing validator and mappings where applicable. *(Amended 2026-12-08: the package also carries the opt-in direct-append band — module 05b — qualified on it by `fdw-direct-write-check.py --stock`.)*
2. Retain SQL identifiers and credentials semantics across stock and fork packages. Resolve the permission-checking identity, including view contexts, before external I/O. Preserve SQL quals, RLS and typed errors. With the hooks loaded, [dynamic statistics](06d-planner-statistics-sources.md) are the default. Plain `EXPLAIN` can fetch metadata while planning eligible unbound scans. It skips scan execution. For local estimates use `lakehouse.stats_source=recorded` with `lakehouse.plan_rows_mode=default`. Under `recorded`, a superuser with `lakehouse.plan_rows_mode=metadata` can still trigger a remote row estimate for an eligible table without a local row count. Workers receive the same pinned work description and correct ownership of each task.
3. Preserve the fork's native time-travel SQL in deparse and logical restore. Test compatible migrations and explicit unsupported-feature errors for stock runtimes. Expose sanitized scan metrics and publication receipt lookups as integration surfaces. A stock reader has no dependency on a publisher, its ledger or TableAM code. *(Amended 2026-12-28: on PostgreSQL 19 one library holds both, and a database with the extension `lakehouse` alone still has none of those objects. A server that names no `lakehouse.publish_database` starts no publisher. See [module 06n](06n-pg-compat.md#managed-tables-on-postgresql-19) and the [packaging record](06p-packaging-review.md).)*
4. Keep the existing FDW COUNT optimization gated until an execution-time plan preserves permissions and snapshot/delete eligibility and has a correct scan fallback. Preserve SQL return types and plan dependencies.

## Independent test package

- Build the FDW using stub native providers with the shared input/result contract. Verify lifecycle, cancellation and mapping authorization. Then link the real reader and run the same SQL assertions.
- Install on stock PostgreSQL and on the fork. Test build/install with feature on and off where applicable, fresh extension install, upgrade from the supported version, and logical schema restore. Verify which native features are available in each distribution.
- Use a Spark-written fixture and compare with an independent reader. Record time to first correct query, required privileges, and roundtrips. Check prepared plans, role changes, invoker/definer views, and deletes with an unchanged manifest row count.

## Renamed settings

### 2026-12-13 · Grouped CTE pivot (pgdatalake #309)

The binary containing #309 registers `lakehouse.cte_pivot`. It replaces
`lakehouse.q4_pivot` without an alias. The extension SQL version is unchanged
and cannot identify which spelling a backend understands.

1. Record the existing values and their sources, including database,
   role and role-in-database defaults. Stage updated server configuration,
   session startup commands and benchmark profiles for the cutover.
2. Drain traffic. Reset persisted old-name defaults with the old library
   still loaded. The old fork rejects attempts to set the new name.
3. Deploy the new binary and staged configuration. Restart PostgreSQL if
   `shared_preload_libraries` loads the module. Reconnecting alone still
   uses the old code in that case. Otherwise recycle the affected sessions.
4. In a backend with the new library loaded, reapply the recorded defaults
   using the new name at the original scopes. On stock PostgreSQL, explicitly
   `LOAD 'anvai_lake_fdw'` where needed. Reconnect as each affected role
   and verify the registered setting after loading, before restoring traffic.

```sql
SELECT name, setting, source FROM pg_settings
WHERE name IN ('lakehouse.cte_pivot', 'lakehouse.q4_pivot');
```

Expect exactly one row for the new name with the intended value. Stock
PG19 defaults to off and can accept the old name as an inert placeholder.
Even a successful `SHOW` of that placeholder does not enable the rewrite.
The fork defaults to on. Reserving the prefix at load warns and removes
legacy placeholders, so an old opt-out can silently lose effect if the
warning is missed. A later `SET` of the old name fails with SQLSTATE 42602.

### 2026-12-13 · Fork administrator settings (pgdatalake #310)

The loaded fork binary determines these names. The extension SQL version
does not change and neither setting has an alias.

| Previous name | Current name | Default |
|---|---|---|
| `lakehouse.telemetry_retention` | `lakehouse.telemetry_max_rows` | 100000 rows per pruning target |
| `lakehouse.experimental_v3_delete` | `lakehouse.managed_v3_tombstone` | off |

Before cutover record the previous configuration, including ALTER SYSTEM,
database, role and role-in-database defaults. Drain sessions and reset the
old names while the old binary is loaded. Update configuration and startup
scripts, deploy the new binary and restart any server that preloads it.
Restore the intended administrator settings under their new names and
original scopes. Reconnect and check `name`, `setting` and `source` in
`pg_settings` after the module loads, before restoring traffic. Stale
defaults can persist in configuration or catalogs while the backend warns,
discards their values and uses defaults. Post-load attempts to set the old
names fail. Both settings still require administrator privileges by default.

The telemetry target controls periodic cleanup, with possible overshoot
across transactions and sessions. See [spec 19](../19-query-shape-taxonomy-and-cost-model.md).
The tombstone switch retains its [limited scope](../18-anvai-lake-dml.md).
