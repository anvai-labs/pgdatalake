# 07 — Transactions, MVCC, and Recovery

The hardest part of the design. Postgres MVCC (tuple versions, WAL, snapshot
xmin/cxmax) and Iceberg MVCC (immutable snapshots, optimistic catalog commits)
are different systems; this doc pins the exact semantics we commit to.

**Qualification update.** [Doc 18](18-anvai-lake-dml.md)
defines the proposed published and managed read contracts, compatible snapshot
cuts and supported DML gates. It supersedes retrying a changed row with
last-writer-wins semantics, assuming a metadata TTL closes a commit recovery
window, and treating PostgreSQL SERIALIZABLE as cross-engine SSI. The older
protocol and phase goals below record design history. Claims about active
capabilities require the tests in doc 18.

## Superseded

**2026-12-22.** §1's table said that a statement sees the catalog ref
snapshot pinned at statement start and that a transaction re-pins per
statement by default. Within `lakehouse.catalog_table_ttl_sec` (default 300 s) a
backend now keeps a table's answer across statements, ended by any commit
of this instance, so another engine's commit in between is seen at the
next statement only when no kept answer is used: in any statement but a
plain `SELECT`, with an age of zero, or once the age has passed (spec 23 §4).

**2026-12-13.** The earlier §2 wording confused the adding snapshot
with the deleting snapshot and implied mutation of a manifest. The
replacement must record the new deletion while preserving prior pins.

3. **Interop: deletions carry via MANIFEST REWRITE** — carried manifests
   touching a deleted path are re-serialized in place with the entry flipped
   to DELETED (original snapshot_id/sequence/metrics preserved) and
   survivors to EXISTING. pyiceberg ≤0.12 plans with discard_deleted
   semantics and does NOT apply cross-manifest deletions, so a DELETED
   entry emitted in the new snapshot's manifest resurrects the file for
   independent readers (caught live in the slice-28 acceptance). The
   Java/Trino rewrite convention is the portable one.

**2026-12-13.** File cuts must preserve subtransaction rollback even with rollover.

     *(amended 2026-12-10: a direct append stages at most
     `lakehouse.direct_stage_max_size` (256 MB) in the transaction and streams
     the rest into the writer, one file per subtransaction run, discarding by
     subtransaction id on abort — module 05c)*


2026-11-21. The original COW replan in sections 2 and 4 could resurrect a row when a new delete file left the data path intact. For the first write profile a source snapshot with Iceberg delete work raises `0A000`. A moved source or rejected overwrite precondition raises `40001`. An ambiguous remote commit raises `40003` and requires reconciliation. The legacy staged worker still needs durable send intent and restart lookup before it can safely recover from that outcome. [Mutation guard](modules/05-iceberg-mutations.md) · [Staged recovery](modules/04a-publisher-recovery.md)

## 1. Visibility model

| Scope | Heap behavior | Iceberg behavior (managed & external) |
|---|---|---|
| Statement | sees a snapshot at statement start | sees the **catalog ref snapshot pinned at statement start** (or transaction start with `lakehouse.mvcc = transaction`); since 2026-12-22, within `lakehouse.catalog_table_ttl_sec`, the ref of an answer the backend kept at an earlier statement while no commit of this instance has ended it, for a plain `SELECT` (spec 23 §4) |
| Transaction | consistent across statements | re-pins per statement by default; `SET lakehouse.mvcc = transaction` pins at `BEGIN` (snapshot-honest REPEATABLE READ-like); since 2026-12-22 a plain `SELECT` within `lakehouse.catalog_table_ttl_sec` keeps the ref of an earlier one until a commit of this instance ends it, so another engine's commit in between is seen once the age has passed (spec 23 §4) |
| Own uncommitted writes | visible via self-MVCC | visible via an **in-transaction overlay**: staged batches + a local delete-set are read back before commit |
| Other backends' uncommitted writes | invisible | invisible (only committed snapshots are readable — same as heap) |
| REPEATABLE READ / SERIALIZABLE | full PG semantics | pinned-at-BEGIN snapshot; SERIALIZABLE adds **conflict detection on commit** (§3) |

The overlay (own uncommitted writes visible to own reads) is mandatory —
`INSERT … RETURNING`, `UPDATE … WHERE id IN (SELECT …)`, triggers reading the
mutating table all depend on it. Implemented as an AM-private ephemeral row store
per (rel, xid) in backend-local memory (+ spill files > `lakehouse.overlay_spill_mb`,
default 64MB, in `pg_tmp`), deleted at commit/abort.

## 2. Commit protocol (managed write, single table)

```
PRE-COMMIT (at CommitTransaction):
  1. flush staged batches → Parquet data files / DV blobs in <location>/data
     *(amended 2026-12-13: direct append may switch from buffered staging
     to streaming per relation. Each streamed file has exactly one owner,
     and an owner may span many files. See modules 05c and 05d.)*
  2. build Iceberg commit: AppendFiles / OverwriteFiles / (Eq)DeleteFiles
     + requirements [AssertRefSnapshotId(main, base_snapshot)]
  3. commitTable via catalog, retry ≤ lakehouse.commit_retries w/ backoff
     *(amended 2026-12-09: `lakehouse.commit_retries` is a GUC — integer 0–20,
     default 3 attempts after the first — read at every APPEND commit on both
     write faces and by the publisher, but not used for an append to a managed
     table with a published base (2026-12-26, spec 15 §3.6); overwrites never retry inside the
     writer, which must not re-plan them; every commit also asserts the
     fresh base's current schema id and the default spec id the files were
     written for)*
       - on requirement conflict: re-plan the delta (re-read affected files'
         current state), rebuild commit, retry (bounded)
COMMIT:
  4. mark pg_lakehouse_table snapshot pointer, invalidate relcache for self
  5. WAL: only the pg_class/pg_lakehouse_table catalog row updates (normal WAL)
POST-COMMIT (async):
  6. reportMetrics to catalog
ABORT:
  7. staged files are orphans → orphan GC after lakehouse.orphan_grace_period
```

*(M2 slice 28 amendment, 2026-11-20 — UPDATE/DELETE are copy-on-write.)*
`tuple_update`/`tuple_delete` never touch bytes: the scan encodes each row's
identity as a TID `(base-snapshot task, row index)`, and the DML hook records
a **tombstone** `(file path, row index)` in the transaction's per-relation
write state. Reads in the same transaction filter tombstoned rows (read-your-
deletes); staged new rows ride the existing own-writes overlay and remain
sub-xact prunable (tombstones carry per-row subxact ids too — a rolled-back
DELETE never rewrites a file). *(2026-12-25.)* Each staged row and each
tombstone also carries the command that made it, and a scan honours only those
older than its snapshot's command, as for a heap: a statement does not read its
own rows, and an open cursor stays as it was. A row that this transaction
deleted before is `TM_SelfModified`. An `UPDATE` or `DELETE` that meets a row
twice therefore changes it once, `MERGE` raises `21000`, and all three raise
`27000` when the row was changed before the statement opened its scan, as by a
statement trigger. A function that changes the table while the scan is open,
called for each row or in `score = (SELECT f())`, is refused with `55000`, as
before. So is an `UPDATE` or `DELETE` of a table under an open cursor that has
fetched from it, which a heap allows. Two parts of one statement that change the same
table (`WITH d AS (DELETE …) DELETE …`) are refused with `55000` too, because
two scans could have found the row. Since this change that includes a second
part whose every row the first had already deleted; before, it skipped those
rows (`managed-own-writes-check.py`). A cursor starts the scan of a table when a
`FETCH` first reads that table, and that can be after a savepoint. If the
transaction's first write to the table came after the savepoint too, `ROLLBACK TO`
frees the whole write state under the cursor. An open scan can also see write state
appear: a function called by an `INSERT` can have the cursor, whose snapshot then
includes that `INSERT`. And a rollback can undo a row that the cursor has given: the
query of a `LANGUAGE sql` function that returns a set begins at the first `FETCH`, so
it can see a change that is younger than the cursor. One counter goes up when write
state is made or freed, when it gets a record of the deletions in one more file, and
at each rollback of a subtransaction. When it has changed, a scan looks its write
state up again and goes on behind the last own row that it gave. Each staged row has
a number that rises and is never used again, so the scan finds the place also if that
row is undone and others are in its place. The scan also keeps the record of the
deletions in the file that it reads. It looks that up again at each batch, and
whenever the counter has changed. In a bound scan own writes never appear. The
readers' filters, scan helpers and parallel workers are for a scan whose snapshot sees
no change of its transaction. Changes that it does not see do not count: an `INSERT`
that reads its own table may have helpers.
At PRE-COMMIT, before the staged-row push:

1. **Rewrite pass** — each tombstoned file is re-read FROM THE BASE SNAPSHOT
   (never the catalog's current snapshot: that would race a concurrent
   writer; the commit's liveness check is the backstop) and its surviving
   rows are re-encoded exactly like staged rows into the flush pipeline.
2. **One overwrite snapshot** — rewritten files + staged rows are ADDED;
   every touched original becomes a DELETED entry; summary says
   `operation=overwrite` with deleted-data-files/deleted-records.
3. **Manifest replacement · amended 2026-12-13.** Write a new manifest
   for each touched input. Drop prior deletions. Mark each newly removed
   file DELETED with the deleting snapshot ID, preserving the file's data
   and file sequences, row count and metrics. Resolve inheritance before
   marking surviving entries EXISTING. Keep old manifests intact for
   pinned readers. Separate deletion-only manifests can resurrect files
   in readers that skip deleted entries. See [05d](modules/05d-parquet-emission.md#manifest-replacement-and-repeated-cow--2026-12-13).
4. **Lost-update protection** — every retry attempt re-verifies each deleted
   path is still live in the fresh base (via plan_scan's DELETED
   exclusion); a concurrent writer that removed or rewrote the file aborts
   the commit loudly instead of re-deleting against foreign state.

**Overwrite reads (2026-12-29).** After checking table identity and the
fresh head, the writer uses one ordered list for liveness and carry.
Replacement digest, history and sequence checks still precede use. Each
unpartitioned manifest is decoded with the writer's field checks. Unchanged
manifests carry measured status counts. The rewrite consults a borrowed
set of deleted paths and retains the unmodified list order. No evidence
survives a retry or substitutes for verifying a committed child.

Required manifest reads may overlap within one storage scope. A window
contains at most eight objects and 8 MiB of declared bytes. A missing,
short, oversized or timed-out required result fails the attempt. A lone
object, an object above that window limit, or a declined window uses
the single-object read with the same length check. An independent
attempt-local store of at most 256 objects and 8 MiB of body capacity
plus path bytes supplies rewrite and optional merge reads. A miss there
uses the original read path. Rewrite and required append recount check
the exact declared length before decoding, including after a cache miss.
Optional merge and retirement leave a manifest in place if the length
differs or a read times out. Length checks assume immutable object names
and cannot detect a same-length replacement. These bounds exclude the
decoded scan plan, ordered manifest list and the single object being
processed.

A full-path hash index locates each transaction's tombstone file. The
ordered file vector still defines rewrite order. A rollback removes
abandoned files from both structures. Each survivor visits attributes in
order and advances its projection ordinal only for live attributes.

Executor contract: non-FDW UPDATE fetches the old row via
`tuple_fetch_row_version` — a point read of the encoded (task, rowidx) from
the pinned base file. The current scan batch can supply a live row of
the same task after the usual origin, address and delete checks. Conversion
uses the caller's memory context and leaves the scan row and cursor intact.
Other batches and remapped output layouts keep the reopening path.
`SELECT ... FOR UPDATE` (row locking) is still a clean
feature error (M3).

**Failure windows are explicit:**
- crash between (1) and (3): orphans, cleaned later. No visible effect.
- crash between (3) and (4): the Iceberg commit succeeded; on next metadata
  load Postgres reconciles (remote catalog is source of truth). A user-visible
  anomaly window exists between the remote commit and local reconciliation —
  bounded by `lakehouse.metadata_ttl`; remote-committed data becomes visible then.
  This is the same guarantee class as every other multi-system Iceberg writer.
- catalog commit fails after retries: transaction aborts; data files orphaned.
  **No table is ever committed in part** — that is Iceberg's core guarantee
  and we rely on it. A transaction that wrote several tables commits them one
  after another, so the ones before the failure stay committed. Foreign tables
  come before managed ones, so any error while a managed table commits leaves
  the rows inserted into foreign tables in the lake. The error names
  them, managed and foreign alike, and a conflict is then `40003` and not
  `40001`: a client may repeat a transaction on `40001`, and these tables would
  get its changes twice. This covers failures at a catalog. A serialization
  failure that PostgreSQL itself raises after the catalog commits, at
  `SERIALIZABLE`, is still `40001`. *(2026-12-25; until then such a conflict was
  `40001`.)*

*(M2 slice 29, 2026-11-20 — MERGE needs no new AM code.)* `MERGE INTO`
decomposes entirely through the slice-28 DML contract: matched UPDATEs/
DELETEs use `tuple_fetch_row_version` + tombstone capture (one overwrite
commit at PRE-COMMIT), NOT-MATCHED INSERTs use the staging path. Live:
matched UPDATE + NOT-MATCHED INSERT + matched DELETE + NOT MATCHED BY
SOURCE delete verified against pyiceberg ground truth. **Two-writer
ceremony (closes 13-review #1's tail):** (A) foreign writer commits, PG
commits on top — carried forward, readers agree; (B) a PG transaction open
across a foreign commit takes the AssertRefSnapshotId 409, retries from the
fresh base, readers agree; (C) PG tombstones a file a foreign writer
concurrently rewrites — the overwrite liveness check aborts loudly, clean
rollback, readers agree. Independent-reader agreement verified with
pyiceberg after every commit kind (append, overwrite/MERGE, foreign
append/rewrite).

## 3. Isolation & conflict semantics

- **Read Committed (default)**: statement-level snapshots; two concurrent writers
  to the same table both succeed unless their file sets overlap after re-plan —
  Iceberg commit-time requirements detect overlap and we retry; non-overlapping
  updates commit independently (row-level conflicts within the same file are
  resolved by COW rewrite re-reading the file at retry time — last writer wins
  per-row, documented as Iceberg semantics, *not* PG row-lock semantics).
- **REPEATABLE READ**: BEGIN-pinned snapshot; commit conflict →
  `iceberg_serializable_failure` (40001-class) like PG's RR.
- **SERIALIZABLE**: same as RR + we set `AssertCreateSnapshotUnchanged`-style
  requirements; SSI read-write edge tracking is *not* propagated to Iceberg
  (documented limitation: SERIALIZABLE means RR conflict detection, not full SSI,
  across mixed engine tables). A WARNING is emitted once per session when a
  SERIALIZABLE transaction mixes heap and iceberg writes.
- **Row locking**: `SELECT … FOR UPDATE` on iceberg tables → ERROR v1
  (no row locks exist in Iceberg); advisory locks + `lakehouse.lock_table()` helper
  (a dedicated Iceberg table for application-level locks) cover the need (v2).

## 4. Multi-table atomicity

- REST catalog advertising multi-table commit (`CommitTransactionRequest`): all
  tables in one atomic catalog transaction. Postgres-side ordering: all remote
  commits must succeed or none is reported committed — implemented by staging
  all `commitTable` payloads and sending them in one `transactions` request.
- Non-supporting catalogs (Glue, Nessie native): **two-stage commit with journal**:
  1. write a pending-commit journal row (WAL-protected) listing per-table commits
  2. commit tables sequentially; on first failure, run compensating
     rollback commits (reverse operations) for already-committed tables
  3. mark journal `completed` at Postgres commit
  Crash between remote commit and journal completion → recovery at startup
  reconciles: completed-journal tables stay committed; incomplete journals roll
  forward (all-or-nothing was already established remotely) or roll back per the
  compensation rule. Mixed heap+iceberg transactions: **heap commits first**, then
  iceberg remote commits; if the remote phase fails, the heap part is already
  committed → we report ERROR `iceberg_commit_failed_partial` with the journal id
  for manual/automated repair (`lakehouse.repair_transaction(journal_id)`).
  This is a documented, unavoidable boundary of two independent commit systems —
  honest and rare (only non-REST catalogs + mixed tables).

## 5. WAL, replication, recovery

- Data is WAL-free (object storage is the durability). Catalog-row changes and the
  commit journal are WAL-protected as usual.
- **Physical streaming replication**: replica reads Iceberg tables from the same
  remote catalog (read-only IO contexts); staged overlays of uncommitted
  transactions are NOT replicated (they're backend-local). Snapshot-visible state
  on replica = committed remote snapshots at replay position. Consistent with
  logical semantics; document that a replica can see a *newer* remote snapshot
  than its replay position if another engine committed concurrently (unavoidable,
  bounded by `metadata_ttl`).
- **Logical replication**: managed iceberg tables publish like normal tables
  (row-image decode from the overlay at decode time — changes are decoded from
  the journal + staged commit payload, not from WAL row images, since data is not
  in WAL). v2: logical decoding plugin reading journal. v1: publication on
  iceberg tables → ERROR "logical replication of iceberg tables: v2".
- **Crash recovery**: nothing to redo (remote commits are atomic); journal
  reconciliation only.

## 6. What we explicitly do NOT claim

- Not single-system ACID across heap+iceberg on non-multi-commit catalogs (§4).
- Not serializable cross-engine (another engine's snapshot discipline is theirs).
- Not sub-millisecond OLTP update latency (object-storage round trips per
  transaction commit: expect ≥ 1 RTT × (1 + retries) per table touched; tuned for
  analytical + micro-batch + app-server workloads, not point-update TPS).

## TRUNCATE (landed 2026-12-04, spec 22 follow-up Slice 3)

`TRUNCATE` is transactional on managed tables and never a local relfilelocator
reset. A table from an earlier transaction is detected in the TableAM
`relation_set_new_filelocator` callback by `rd_createSubid` being invalid; a
same-transaction table truncated under a savepoint reaches the same callback
and is told apart from CREATE by its `pg_class` row already existing (CREATE
has none yet at callback time).
`cow` commits an overwrite snapshot that deletes every live base file and adds
none at `PRE_COMMIT` (`AssertRefSnapshotId`; a concurrent writer is `40001`, or
`40003` once another table of the transaction is committed).
`staged` removes the table's unpublished ledger rows with a plain MVCC
`DELETE` inside the truncating transaction (older snapshots keep them,
`ROLLBACK` and `ROLLBACK TO SAVEPOINT` restore them, the publisher never
selects them) and commits, at `PRE_COMMIT`, an overwrite of the catalog base
readers pin to (spec 15 §3.4: `managed_tables.base_snapshot_id`, else the
largest published snapshot id), proven against the same query's answer
through `pg_datalake_write_matches_scan`; the table's base is
moved to the new snapshot, so that readers follow. *(Superseded 2026-12-26:
the move came after the lake's commit; it now comes before, with the
snapshot's id fixed beforehand, spec 15 §3.6.)* A catalog head past the
ledger's base is `55000` (publication in flight). Mixing a truncate with
writes in the same transaction is refused (`55000`) for a table from an
earlier transaction; a table created in the same transaction may be written
and then truncated — heap-like and ROLLBACK-safe: the truncate hides the
transaction's own rows without discarding them, so `ROLLBACK TO SAVEPOINT`
or a failed multi-table statement brings them back — and `ON COMMIT DELETE
ROWS` on a table created in the same transaction is refused (`0A000`). The
intent is armed only after every fallible step (the ledger `DELETE` and the
base read), so a `TRUNCATE` that errors inside a savepoint leaves nothing to
roll back and commits nothing.
