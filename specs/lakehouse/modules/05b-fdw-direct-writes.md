# FDW direct writes (proposed band)

**Status: PROPOSAL — not implemented.** Until this band is qualified, the
read-only refusal in [spec 18 §3c](../18-anvai-lake-dml.md#3c-external-fdw-writes-fail-closed-by-construction)
remains the contract for external tables. Nothing here changes a released
behavior, an extension version or the stock package.

**Read** [shared contracts](00-integration-contracts.md), [spec 22](../22-managed-vs-fdw-shapes.md#3-target-contract-intentional-differences-vs-parity-requirements)
and [module 05](05-iceberg-mutations.md). **Own** the foreign-modify
callbacks of `lakehouse_fdw` (a new `fdw_modify.c`, listed in the stock
package's `SHARED_SOURCES` so both builds carry it), the `writable` table
option and their fixtures. Do not modify the managed TableAM write path, the
publisher or the Rust writer: this band reuses `pg_datalake_write_new`,
`pg_datalake_write_push`, `pg_datalake_write_flush`, `pg_datalake_write_commit`,
`pg_datalake_write_commit_result_free` and `pg_datalake_write_free` unchanged.
[Spec 17](../17-anvai-lake-product.md#3-visibility-contract-and-customer-workflow)
keeps the product decision — direct writes, no publication coalescing; its
former "per statement" wording for the commit unit is superseded by the
§2 commit boundary here (dated note in spec 17).

## 1. Why it is a separate band

The two faces have different jobs over one core (spec 22 §3):

- **Managed tables** keep every acknowledged row in WAL-backed local state
  (`lakehouse_delta_segments`) and publish it as fewer, larger Iceberg
  snapshots. Cheap commits, delayed visibility, a publisher to operate.
- **External tables** are owned by another system. A PostgreSQL `INSERT`
  into one should appear in the catalog as soon as PostgreSQL reports
  success, with no local copy of the data and nothing to publish later:
  **direct to Iceberg**. Simpler, not cheaper — every transaction pays the
  object-store round trips and produces its own files.

The cost profile is the reason to gate it. A one-row transaction produces a
one-file snapshot; the small-file debt that [spec 18 §3b](../18-anvai-lake-dml.md#3b-operations-fragmentation-and-maintenance-explicit-caveat)
documents for the managed COW path applies here to *every* insert. The band
is therefore opt-in per table, append-only at first, and qualified with the
same independent-oracle discipline as the managed COW profile.

## 2. Shape of the first band: opt-in append

| Aspect | Contract |
|---|---|
| Opt-in | Foreign-table option `writable 'true'` (`LOPT_TABLE` in `lakehouse_opt_specs[]`). A table without it keeps today's behavior bit for bit, including the T6 refusal control. `IMPORT FOREIGN SCHEMA` never sets it. |
| DML | `INSERT` (and `COPY FROM` through the FDW's batch-insert path) only. `IsForeignRelUpdatable` reports the `INSERT` bit (`1 << CMD_INSERT`) alone; `ExecForeignUpdate`, `ExecForeignDelete`, `ExecForeignTruncate` and both direct-modify callbacks stay `NULL`, so core refuses them with `0A000` exactly as today. |
| Callbacks | `BeginForeignInsert` / `EndForeignInsert` open and release one write session per foreign table per transaction; `ExecForeignInsert` stages one row; `ExecForeignBatchInsert` stages a batch and reports every row inserted. `PlanForeignModify` stays `NULL` (no returning of remote identities). |
| Commit boundary | Rows are staged per statement and committed **once per transaction per table at `XACT_EVENT_PRE_COMMIT`**, as `postgres_fdw` and the managed cow face do. `ROLLBACK` and `ROLLBACK TO SAVEPOINT` leave no snapshot and no referenced object. "No publication coalescing" means there is no publisher to wait for — it does not mean a non-transactional commit per statement; that alternative is rejected because it would make `ROLLBACK` report success for data the catalog already keeps. |
| Commit content | One append snapshot per table: `AssertTableUUID`, `AssertRefSnapshotId(main, base)`, schema-id assertion; files written to immutable names under the table location before the commit; nothing is marked published before the catalog verifies the commit. |
| Conflict | A moved `main` is retried with backoff from the fresh head (appends rebase cleanly), bounded by `lakehouse.commit_retries` — specified in spec 07 §2, not yet a GUC in the code, so the band must add it or pin a fixed bound; the conflict is then `40001` through `lakehouse_commit_errcode`. An ambiguous remote outcome is `40003`-class and must be reconciled (shared remote commit outcome protocol, module 05). |
| Credentials | The `USER MAPPING` of the role core checked for the relation (`checkAsUser`, else the session user) — the same identity the scan path uses. Storage credentials come from that mapping; nothing is stored in `reloptions` or foreign-table options, so `pg_dump` stays secret-free. |
| Release | The write session is owned by the executor's query context with a memory-context callback plus a transaction callback: a cancelled statement, `statement_timeout`, ERROR or abort releases the native session. Objects uploaded by an aborted transaction are orphans under the table location and follow spec 07 §2's orphan rule; they are never referenced by a snapshot. |

## 3. Refusals and errors

| Statement or condition | Result |
|---|---|
| `INSERT` into a table without `writable 'true'` | core `0A000` (today's T6, unchanged) |
| `UPDATE`, `DELETE`, `TRUNCATE`, `MERGE` on a writable table | `0A000` (shared-writer COW needs module 05's qualification) |
| Time-travel-pinned table: `snapshot_id` option or `FOR … AS OF` | `0A000` before any staging — a pin is a read contract |
| `ON CONFLICT`, `RETURNING ctid` or any system column | `0A000` (no unique constraints or row identity exist in Iceberg) |
| `PREPARE TRANSACTION` with a pending foreign insert | `0A000` — the catalog commits at `PRE_COMMIT`, which two-phase commit cannot span |
| Table absent from the catalog, or schema different from the local definition | `08000`-class at first staging; no implicit `CREATE TABLE` |
| `main` moved by another writer after the retries | `40001` |
| Catalog commit attempted, outcome unknown | `40003`-class; exactly one snapshot after reconciliation, never two |

## 4. Qualification tests (all required before the band ships)

| # | Case | Asserts |
|---|---|---|
| F1 | `INSERT` then `COMMIT`, no concurrency | exact read-back through the FDW; an independent reader (Trino or pyiceberg) agrees at the new snapshot; the pinned older snapshot still returns the original rows; one append snapshot, one file set |
| F2 | `INSERT` then `ROLLBACK`; `INSERT` in a savepoint then `ROLLBACK TO` | no new snapshot; the committed append excludes the rolled-back rows; no object referenced by any snapshot |
| F3 | `COPY FROM` across a batch boundary and a file-size boundary | one append snapshot; rows exact; files respect the target file size; `inserted` counts match |
| F4 | Concurrent writer moves `main` (compatible append) | rebased and committed once; a non-rebaseable change is `40001` with no partial state |
| F5 | Cancel (Ctrl-C, `pg_cancel_backend`) or `statement_timeout` mid-`COPY` | session released (no "resource was not closed"), no snapshot, only orphans |
| F6 | Permissions | a role without `INSERT` is refused by core; an auto-updatable definer view stages with the VIEW OWNER's mapping; the same table read back uses the same identity |
| F7 | Every refusal in §3 | the stated SQLSTATE, before any staging or catalog request |
| F8 | Lost catalog reply after acceptance | `40003`-class reported; reconciliation shows exactly one snapshot; the retry does not duplicate |
| F9 | Packaging | unmodified PostgreSQL 19 PGXS build and the fork build both compile and link; `pg_dump`/restore of a writable table round-trips the option and no secret; the T6 control still passes on a non-writable table |
| F10 | Two writable tables in one transaction, second commit fails | the first table's snapshot is committed (spec 07 §4's documented boundary for independent commit systems); reported with the table names for repair |
| F11 | Fragmentation canary | files and bytes produced per single-row transaction reported to the operator; the product doc's cost statement holds |

Fixtures follow [the qualification module](08-qualification.md): an
independent row oracle, exact pins and catalog request counters. F1–F3 and
F7–F9 run against the fake REST origin; F4 and F8 need a writer that can move
`main` between requests (the existing catalog-reply-loss fixture pattern).

## 5. Out of this band

Shared-writer `UPDATE`/`DELETE` (module 05's T-matrix and deletion
lineage), `MERGE`, `ON CONFLICT` and uniqueness, schema evolution, partitioned
or nested/variant columns (the import path already refuses nested types),
multi-table atomic commits across catalogs, and any publication coalescing
for external tables. Each needs its own module and its own tests; none is
implied by landing this band.

## 6. Supersession record

When this band lands, amend spec 18 §3c and spec 22's DML row with a dated
`## Superseded` entry (RULES §7) and move F1–F11 into the boundary-contract
table of module 05 next to T6. Until then both documents describe the
read-only FDW, and that is the contract.
