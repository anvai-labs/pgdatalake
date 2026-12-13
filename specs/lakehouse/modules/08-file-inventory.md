# Owner inventory and file health

2026-12-13 · Managed extension 1.44 and stock PostgreSQL 19 package 1.2-fdw

An administrator can grant the two functions to a table owner. The functions
run with the invoking role's privileges. Neither has a PUBLIC execution grant.
The credential-taking `lakehouse.scan_files` keeps its existing permissions.

```sql
GRANT USAGE ON SCHEMA lakehouse TO sales_owner;
GRANT USAGE ON FOREIGN SERVER sales_catalog TO sales_owner;
GRANT EXECUTE ON FUNCTION lakehouse.data_files(regclass, bigint),
    lakehouse.table_health(regclass, bigint) TO sales_owner;

SET ROLE sales_owner;
SELECT * FROM lakehouse.table_health('sales.orders');
SELECT snapshot_id_resolved, file_path, record_count, file_size_in_bytes
  FROM lakehouse.data_files('sales.orders', snapshot_id => 123456789)
 ORDER BY file_size_in_bytes;
RESET ROLE;
```

Provision an individual mapping for the role on the attached server. Each
invocation locks the relation, checks owner authority, table-wide SELECT and
server USAGE, and resolves the current role's mapping. A PUBLIC mapping
alone is insufficient. The checks also apply to prepared statements.
Relations with row-level security enabled are refused. Ordinary tables,
other FDWs, unattached managed tables, inline managed endpoint or identity
overrides and capture-bound managed tables are outside this interface.

## Choosing the snapshot

| Attachment | Default when the argument is NULL | Named snapshot |
|---|---|---|
| Unpinned external or managed COW | Current snapshot of the observed table | A positive ID in that table's history |
| Attachment with a snapshot option | Configured ID | Same ID only |
| External bound server | Configured exact pin required if the argument is absent | Explicit ID subject to the configured pin, UUID, storage root and bound reader checks |
| Unpinned legacy staged | Published base visible to the statement, with the same legacy ledger fallback as a staged read | Same base only |

A staged table without a published base makes no remote request. The listing
is empty, health returns a NULL snapshot and no named ID is accepted.
A table with no snapshots has the same empty result for an unpinned read.
An existing snapshot with no data files returns its ID in health. An absent
or conflicting snapshot raises an error. Each call observes the table once.
Use the returned ID on subsequent calls when the table can advance.

The inventory covers the physical published files. Local transaction writes,
unpublished segments and local tombstones are excluded. An operator with
ledger access can check pending committed segments separately on the fork.

```sql
SELECT count(*) AS pending_segments, coalesce(sum(row_count), 0) AS pending_rows
  FROM lakehouse.lakehouse_delta_segments
 WHERE relid = 'sales.orders'::regclass AND NOT published AND authority_id IS NULL;
```

## Results and limits

`data_files` returns a bigint snapshot ID, a text file URI and bigint
record and byte counts. Only live data entries appear. Counts precede delete
application. The [snapshot planner](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/scan.rs)
separates delete entries and drops deleted files. Inventory stops before
opening any data or delete object. Metadata and manifest requests still
require catalog and storage access. The supported paths are canonical S3
objects under the table root, using the scoped reader's component checks.
A path containing credentials, a query, a fragment or a noncanonical
component in a live data or delete entry fails the call. Provider error text is withheld from SQL.

`table_health` resolves only the target size. An unsupported writer codec
does not block read-only health checks. It returns one row. The snapshot, target bytes, live file count
and small file count are bigint. Total bytes and the small file ratio are
numeric. A file is small exactly when `4 * file_size_in_bytes < target_bytes`.
The calculation uses 128-bit integers before conversion to numeric.
The ratio is the small file count divided by the live file count, or NULL
for zero files. No action runs automatically. A ratio above 30% is advisory.
The 50% scheduling proposal remains deferred.

The target is the [writer policy](05d-parquet-emission.md) for this relation
at inspection time. Local overrides precede Iceberg properties, followed by
the package fallback for staged publication or the session defaults for
direct writes. Without a published staged base there is no remote metadata
to supply table properties. A historical snapshot still uses the observed
table's current properties. The value does not reconstruct the original
writer configuration of each file.

## Verification

The [SQL regression](../../../src/test/regress/lakehouse/sql/file_inventory.sql)
covers the fork upgrade, explicit grants and an empty staged base with a
pending local segment. The [loopback fixture](../../../src/test/lakehouse/fixtures/file-inventory-check.py)
runs on both packages. It generates synthetic manifest lengths, including a
total above signed bigint, and deliberately supplies no data or delete
objects. It checks install and upgrade, role changes on a prepared query,
individual mappings, pin restrictions, bound UUID checks, exact threshold
arithmetic, current and historical snapshots, and the observed request log.
Its results establish local runtime behavior against a fixture.

## Legacy heads and restored files · 2026-12-13

For an unpinned table without snapshots, the legacy head value -1 has the
same empty result as a missing current ID. Explicit pins still require a
unique match. Never infer an empty table from an unresolved head with
history.

The unbound planner still honors historical cross-manifest tombstones.
A later file sequence proves a re-add of the same path. Compare it with
the greatest deleting manifest sequence independent of manifest order.
An ADDED entry can inherit its file sequence from its manifest. A data
sequence alone cannot establish a re-add. If order is unknown, retain the
legacy exclusion. Bound inventory follows the union of live entries.

### Historical file ordinals · 2026-12-13

Older ADDED entries could carry the file index instead of the commit
sequence. Use the containing manifest sequence for an addition. For an
EXISTING entry, a file sequence later than its own manifest is invalid
as evidence of restoration. An unbound scan records when it needs the
legacy mask. Reject overwrites that depend on the mask, since removing a
tombstone from one manifest could revive rows from another. A historical
source stays readable. Inventory never repairs the source implicitly.

### Resolving a default snapshot · 2026-12-13

For an unpinned default use the same history check as [05d](05d-parquet-emission.md#snapshot-and-capture-identity--2026-12-13).
A supplied main must be a branch that agrees with current-snapshot-id.
Refuse a conflict for both data_files and table_health. A permitted
explicit snapshot still resolves independently by its unique ID. Keep
the existing managed and bound pin checks in front of that lookup.
