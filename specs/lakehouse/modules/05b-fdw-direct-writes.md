# FDW direct writes (opt-in append band)

**Status: IMPLEMENTED 2026-12-08** (`fdw_modify.c`, qualified by
[fdw-direct-write-check.py](../../../src/test/lakehouse/fixtures/fdw-direct-write-check.py)
on the fork build and on the stock PG19 package; regress
`fdw_writes`). The read-only refusal in [spec 18 §3c](../18-anvai-lake-dml.md#3c-external-fdw-writes-fail-closed-by-construction)
is superseded for tables that opt in and remains the contract for every
table that does not. *(Superseded 2026-12-08: this page opened as "PROPOSAL
— not implemented … Until this band is qualified, the read-only refusal
remains the contract for external tables.")* §7 records where the landed
band differs from the proposal below; the proposal text is kept as written.

**Read** [shared contracts](00-integration-contracts.md), [spec 22](../22-managed-vs-fdw-shapes.md#3-target-contract-intentional-differences-vs-parity-requirements)
and [module 05](05-iceberg-mutations.md). **Own** the foreign-modify
callbacks of `lakehouse_fdw` (`fdw_modify.c`, listed in the stock
package's `SHARED_SOURCES` so both builds carry it), the `writable` table
option and their fixtures. Do not modify the managed TableAM write path, the
publisher or the Rust writer: this band reuses `pg_datalake_write_new`,
`pg_datalake_write_push`, `pg_datalake_write_commit`,
`pg_datalake_write_commit_result_free` and `pg_datalake_write_free` unchanged.
[Spec 17](../17-anvai-lake-product.md#3-visibility-contract-and-customer-workflow)
keeps the product decision — direct writes, no publication coalescing; its
former "per statement" wording for the commit unit is superseded by the
§2 commit boundary here (dated note in spec 17). The row encoding the
callbacks stage (the typed row-JSON and the schema JSON the writer opens
with) moved verbatim from `tableam.c` into `lakehouse_rowcodec.c`, a shared
source both faces compile, so both stage byte-identical rows.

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
documents for the managed COW path applies here to *every* insert. The
band is therefore opt-in per table, append-only at first, and qualified with the
same independent-oracle discipline as the managed COW profile.

## 2. Shape of the first band: opt-in append

| Aspect | Contract |
|---|---|
| Opt-in | Foreign-table option `writable 'true'` (`LOPT_TABLE` in `lakehouse_opt_specs[]`; a Boolean, checked by the validator and again on use). A table without it keeps today's behavior bit for bit, including the T6 refusal control. `IMPORT FOREIGN SCHEMA` never sets it. |
| DML | `INSERT` (and `COPY FROM` through the FDW's batch-insert path) only. `IsForeignRelUpdatable` reports the `INSERT` bit (`1 << CMD_INSERT`) alone; `ExecForeignUpdate`, `ExecForeignDelete`, `ExecForeignTruncate` and both direct-modify callbacks stay `NULL`, so core refuses them with `0A000` exactly as today. `PlanForeignModify` stays `NULL` (no returning of remote identities). |
| Callbacks | `BeginForeignInsert` / `EndForeignInsert` open and release one write session per foreign table per transaction; `ExecForeignInsert` stages one row; `ExecForeignBatchInsert` stages a batch and reports every row inserted. *(Amended 2026-12-08, §7: core in this tree calls `BeginForeignModify`/`EndForeignModify` for INSERT into a plain foreign table and `BeginForeignInsert`/`EndForeignInsert` for COPY and for tuple-routed foreign partitions — both pairs run one begin/end; the session is opened at the first staged row and released by the transaction callback, not at statement end.)* |
| Commit boundary | Rows are staged per statement and committed **once per transaction per table at `XACT_EVENT_PRE_COMMIT`**, as `postgres_fdw` and the managed cow face do. `ROLLBACK` and `ROLLBACK TO SAVEPOINT` leave no snapshot and no referenced object. "No publication coalescing" means there is no publisher to wait for — it does not mean a non-transactional commit per statement; that alternative is rejected because it would make `ROLLBACK` report success for data the catalog already keeps. |
| Commit content | One append snapshot per table: `AssertTableUUID`, `AssertRefSnapshotId(main, base)`, schema-id assertion; files written to immutable names under the table location before the commit; nothing is marked published before the catalog verifies the commit. *(Amended 2026-12-08, §7: the unchanged writer asserts the table UUID and the `main` ref for an append and the schema id only for an overwrite; the snapshot carries the schema id resolved at open.)* |
| Conflict | A moved `main` is retried with backoff from the fresh head (appends rebase cleanly), bounded by `lakehouse.commit_retries` — specified in spec 07 §2, not yet a GUC in the code, so the band must add it or pin a fixed bound; the conflict is then `40001`, or `40003` once another table of the transaction is committed. An ambiguous remote outcome is `40003`-class and must be reconciled (shared remote commit outcome protocol, module 05). *(Amended 2026-12-08, §7: the bound is pinned at 3. Landed 2026-12-09: `lakehouse.commit_retries` is a GUC on both packages, default 3, read at each append commit — the FDW band, the managed append and the publisher's publish.)* |
| Credentials | The `USER MAPPING` of the role core checked for the relation (`checkAsUser`, else the session user) — the same identity the scan path uses. Storage credentials come from that mapping; nothing is stored in `reloptions` or foreign-table options, so `pg_dump` stays secret-free. |
| Release | The write session is owned by the executor's query context with a memory-context callback plus a transaction callback: a cancelled statement, `statement_timeout`, ERROR or abort releases the native session. Objects uploaded by an aborted transaction are orphans under the table location and follow spec 07 §2's orphan rule; they are never referenced by a snapshot. *(Amended 2026-12-08, §7: the entry that owns the session lives under `TopTransactionContext`, beyond any executor context, and the transaction callback alone releases it on every end of the transaction.)* |
| Batching | *(Added 2026-12-08, §7.)* `COPY` and batched `INSERT` stage 1000 rows per `ExecForeignBatchInsert`; the per-row path is used for a `RETURNING` list, a `WITH CHECK OPTION` and BEFORE/AFTER ROW INSERT triggers — the conditions `postgres_fdw` applies, because core's batched path projects no RETURNING rows. |
| File size | Local and Iceberg table options over backend defaults, both packages. See [05d](05d-parquet-emission.md). |

## 3. Refusals and errors

| Statement or condition | Result |
|---|---|
| `INSERT` or `COPY FROM` into a table without `writable 'true'` | core `0A000` (today's T6, unchanged) *(amended 2026-12-08, §7: raised by the begin hook with core's message and a hint, not by core)* |
| `writable` with a value that is not a Boolean (a wrapper without the validator) | `HV005` on INSERT and on SELECT alike: `option "writable" requires a Boolean value` *(added 2026-12-08, review round 1)* |
| A foreign table without columns | `0A000` at begin — nothing can be staged *(added 2026-12-08, review round 1: the writer would otherwise refuse the empty row at the commit)* |
| `UPDATE`, `DELETE`, `TRUNCATE`, `MERGE` on a writable table | `0A000` (shared-writer COW needs module 05's qualification) |
| Time-travel-pinned table: `snapshot_id` option or `FOR … AS OF` | `0A000` before any staging — a pin is a read contract |
| `ON CONFLICT`, `RETURNING ctid` or any system column | `0A000` (no unique constraints or row identity exist in Iceberg) |
| `PREPARE TRANSACTION` with a pending foreign insert | `0A000` — the catalog commits at `PRE_COMMIT`, which two-phase commit cannot span |
| Table absent from the catalog, or schema different from the local definition | `08000`-class at first staging; no implicit `CREATE TABLE` |
| Iceberg table of format version 3, or partitioned *(added 2026-12-27)* | `0A000` at first staging, with the writer's reason; the same on every path that opens a writer (§7 item 8). A table whose metadata this build cannot decode keeps `08000`, as reading it does: another format version, or a version 3 schema with a `geometry` or `geography` column |
| Iceberg table with a required column that the definition lacks, or with the property `encryption.key-id` *(added 2027-01-01)* | `0A000`, likewise (§7 item 8) |
| `main` moved by another writer after the retries | `40001`; `40003` once another table of the transaction, managed or foreign, is committed |
| Catalog commit attempted, outcome unknown | `40003`-class; exactly one snapshot after reconciliation, never two |

*(Amended 2026-12-08, §7: `ON CONFLICT` with a conflict target never reaches
the FDW — core's planner refuses it with `42P10`, no unique constraint — and
`MERGE` is refused by core (`0A000`, "cannot execute MERGE on relation"); the
begin hooks refuse `ON CONFLICT DO NOTHING`, the one form core lets past its
own checks on a foreign table, with `0A000`. The schema check at the first
staged row covers column names, format version 2 and unpartitioned tables;
column types are not compared — see §7.)*

## 4. Qualification tests

F1–F11 moved into the boundary-contract table of [module 05](05-iceberg-mutations.md#boundary-contracts-qualified-cow-profile--implemented)
next to T6 when the band landed (§6). They run in
[fdw-direct-write-check.py](../../../src/test/lakehouse/fixtures/fdw-direct-write-check.py)
against a fake REST origin that serves real Parquet files, records every
`commitTable` request and object PUT, and can fault a commit on demand
(a concurrent writer moving `main`, a lost reply, a failed commit); pyarrow
reads the committed data files as the independent row oracle. F1–F3 and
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

*Executed 2026-12-08.* Spec 18 §3c and spec 22's DML row carry dated
supersession entries (RULES §7), F1–F11 sit in module 05's boundary-contract
table next to T6, and the T6 control itself still passes on a non-writable
table (`cow-boundary-check.py`, which PyIceberg backs, and the fake-origin fixture
both pin it).

## 7. Where the landed band differs from the proposal

Each item was forced by the code the band met; the contract above carries
the amendment where it changes one.

1. **`IsForeignRelUpdatable` reports the INSERT bit for every lakehouse
   foreign table, opted in or not.** Core raises `0A000` "cannot insert into
   foreign table" only when `ExecForeignInsert` is `NULL`, and answers a
   missing INSERT bit with `55000` "does not allow inserts" — so a truthful
   bit would have changed T6's SQLSTATE. Reporting the bit keeps the
   read-only refusal exactly what it was: the begin hook raises `0A000` with
   core's message and a hint naming the option. The one observable
   difference is that a view over a non-writable table now passes the
   rewriter's auto-updatable test (`pg_relation_is_updatable` reports the
   bit) and is refused at executor start, by the same `0A000`.
2. **Both callback pairs, one begin.** Plain `INSERT` uses
   `BeginForeignModify`/`EndForeignModify`; `COPY` and tuple-routed foreign
   partitions use `BeginForeignInsert`/`EndForeignInsert`. Neither releases
   anything at statement end: rows and the write session belong to the
   transaction (an entry under `TopTransactionContext`, keyed by relation,
   one per table per transaction), and the transaction callback commits at
   `PRE_COMMIT`, refuses `PRE_PREPARE`, and releases on every end. A
   subtransaction-abort callback drops the rows an aborted savepoint
   subtree staged — the managed path's discipline.
3. **The write session opens at the first staged row, not at begin.** A
   zero-row INSERT opens nothing; a refused begin inside a savepoint leaves
   no entry for a retry after `ROLLBACK TO` to reuse. A cancel or
   `statement_timeout` that arrived while the writer opened the table is
   honored before the first row is staged (`CHECK_FOR_INTERRUPTS` after the
   open): with interrupts held off through COMMIT, a short statement would
   otherwise commit its rows and report the cancellation on the next
   statement.
4. **One identity per table per transaction.** The first statement resolves
   the mapping owner (the role core checked); a later statement through
   another role's definer view is refused (`55000`) rather than staging its
   rows under the first role's credentials. A column-layout change inside the
   transaction after a write is refused the same way (`55000`), as the managed
   path refuses it.
5. **Commit order is first-write order**, so a failing table leaves exactly
   the earlier ones committed and the error names them (F10); the hash that
   holds the entries does not decide.
   The same error context covers a later buffered rollover, row rendering
   or cancellation before the next catalog request. A lost commit reply
   retains 40003. Do not retry earlier tables blindly. (2026-12-13)
6. **The commit bound is pinned at 3 retries** (the managed path's number);
   `lakehouse.commit_retries` remains a GUC to add for both faces together.
   *(Landed 2026-12-09: the GUC exists — `lakehouse.commit_retries`, an
   integer 0–20, default 3 — registered by the shared plan-GUC init so the
   stock package has it, and read at every append commit on both faces and
   by the publisher; overwrites never retry inside the writer. Pinned by the
   regress `gucs` test and the fixture's conflict case, which counts the
   attempts at the default, at 1 and at 0 retries.)*
7. **The writer's append commit asserts the table UUID and the `main` ref**,
   and the schema id only for an overwrite. The appended snapshot carries the
   schema id resolved at open, which stays a valid schema of the table
   (Iceberg never renumbers fields), so a concurrent schema change between
   open and commit leaves the file readable. `AssertCurrentSchemaId` on
   appends is the writer's to add, for both faces at once. *(Landed
   2026-12-09: every commit — appends included, the publisher's too —
   asserts the fresh base's current schema id and the default spec id the
   files were written for; a concurrent schema or spec change between load
   and commit is a conflict that reloads and re-plans the append. Pinned by
   a Rust unit test and the fixture's F1 requirement check.)*
8. **The schema check at the first staged row is by column name, format
   version and partitioning** (the writer's own refusals: `08000`-class
   with the writer's message). *(Superseded 2026-12-27 for the format
   version and the partitioning: a table of format version 3 or a
   partitioned one is refused with `0A000`, because the connection works, the definition is
   right and a retry cannot succeed. The writer reports the class beside its
   message, and one C function maps it for direct inserts, managed
   copy-on-write, the publisher and `rewrite_data_files`; rows of a staged
   table commit locally and are refused at their publish. An absent table, a
   wrong column name or type and metadata that this build cannot decode
   (another format version, a `geometry` or `geography` column) keep
   `08000`.)* *(Added 2027-01-01, by the same route: a table with a
   required column that the definition lacks is refused with `0A000`, since
   a file without it breaks every later read of the column. Only columns of
   the table count: a required field inside an optional struct needs no
   value where the struct is absent. So is a table with the property
   `encryption.key-id`, which asks for encrypted files; this writer stores
   plain ones. An optional column that the definition lacks is allowed and
   reads `NULL` in the new rows. Fixture: `undeclared-columns-check.py`.)* Column *types* are not compared: a hand-written
   definition whose types differ from the Iceberg table's writes a file
   Iceberg may refuse to read. `IMPORT FOREIGN SCHEMA` produces the matching
   definition. Comparing types needs the table's field types through the
   writer's FFI — the band's first follow-up (§8). *(Landed 2026-12-09: the
   writer's session open now requires every written column's local type to
   equal the table's current field type and refuses otherwise, on both
   faces — `08000` at the first staged row here, with both types named. The
   sentence above about `IMPORT FOREIGN SCHEMA` does not hold for one
   case, which the strict rule refuses on purpose: a `fixed(n)` field
   imports as `bytea`, whose local type is `binary`, and the writer emits
   BYTE_ARRAY for it — a file a fixed-length field may not accept. Such a
   table stays readable and refuses appends until the writer emits
   fixed-length arrays; every other imported type — `time`, `uuid`,
   `decimal(p,s)`, the primitive widths — round-trips exactly.)*
9. **Batching follows `postgres_fdw`'s conditions** (1000 rows; the per-row
   path for `RETURNING`, `WITH CHECK OPTION`, row triggers, a zero-column
   table), because core's batched insert projects no `RETURNING` rows —
   a batched `INSERT … RETURNING` would return nothing.
10. **2026-12-13.** [05d](05d-parquet-emission.md) sizes encoded output.
    F3 checks compressible COPY data on both packages. Section 8 type
    equality and the checked role remain mandatory.
11. **Cell values the shared codec refuses** (an infinite date or timestamp,
    NaN floats, a type outside the primitive mapping) are refused at the
    commit, with the managed path's messages — the codec is shared verbatim,
    wording included. The NaN refusal is pinned on both faces
    (`staged_insert` for the managed path, the FDW fixture for this band).
12. **The opt-in is read at each statement's begin.** `ALTER FOREIGN TABLE …
    OPTIONS (SET writable 'false')` inside a transaction does not touch the
    rows already staged for that transaction: they commit.
13. **`DROP FOREIGN TABLE` after an insert in the same transaction** still
    commits the staged rows: the entry keeps its own copy of the table's
    name, descriptor and identity, and the drop stays local-only, as for any
    foreign table.
14. **Commit order is pinned across OIDs**: the fixture runs the two-table
    case over six pairs of foreign tables in both write orders, the failing
    table second each time (review round 1, finding 5). The entry hash
    iterates buckets in index order and, within a bucket, in insertion order
    (this tree's dynahash appends at the chain's tail), so for a pair in two
    different buckets one write order disagrees with a hash-ordered commit,
    and for a pair in one bucket both agree with it; with eight buckets a
    pair catches the mutation with probability about 7/8 and six pairs miss
    it only with probability about (1/8)^6. *(Amended 2026-12-09, review
    round 2: the earlier wording claimed a hash-ordered commit "cannot pass
    by the luck of one OID draw", which overstated the same-bucket case.)*

15. Above `lakehouse.direct_stage_max_size` an owner can span several files.
    Discard every file for an aborted subtransaction. [05d](05d-parquet-emission.md)
    describes separate encoder, spool and upload budgets.

## 8. Follow-ups

- ~~Compare column types at the first staged row against the Iceberg table's
  field types (a writer FFI export), and refuse a mismatch there.~~ *(Landed
  2026-12-09: `write_table_open` compares the local type with the table's
  current field type for every column and refuses a difference — decimal
  precision and scale, the timestamp variants and fixed lengths included —
  pinned by Rust unit tests (a narrowed type; a `binary` definition for a
  `fixed(16)` field, the definition `IMPORT FOREIGN SCHEMA` produces), the
  FDW fixture (`ev_narrow`) and the managed cow path
  (`managed-analyze-check.py`).)*
- ~~`lakehouse.commit_retries` and `AssertCurrentSchemaId` on appends: writer
  changes that both faces take together.~~ *(Landed 2026-12-09: §7 items 6
  and 7.)*
- ~~Rows are held in the transaction's memory until pre-commit, as on the
  managed cow path; a bounded-memory COPY needs the writer to accept a
  subtransaction-aware discard.~~ *(Designed 2026-12-09 and landed 2026-12-10:
  [module 05c](05c-fdw-bounded-staging.md) — staged below
  `lakehouse.direct_stage_max_size` (256 MB by default), streamed into the
  writer above it, with files that never mix subtransactions and a discard
  from a subtransaction id; the managed cow path keeps its shape.)*

## 9. Superseded

The decisions this page replaced, with date and reason (RULES §7); the
amended text stays in place with its dated note.

| Decision | Superseded | By |
|---|---|---|
| Status "PROPOSAL — not implemented; the read-only refusal remains the contract for external tables" | 2026-12-08, #223 | The band landed and is qualified (F1–F11); read-only remains the contract for every table without `writable 'true'`. |
| §2 "Callbacks": `BeginForeignInsert`/`EndForeignInsert` open and release the session | 2026-12-08, #223 | Core in this tree calls `BeginForeignModify` for a plain `INSERT`; both pairs run one begin, the session opens at the first staged row and the transaction callback releases it (§7 item 2). |
| §2 "Commit content": a schema-id assertion on every commit | 2026-12-08, #223 | The unchanged writer asserts the schema id only on an overwrite; the append's snapshot carries the schema id resolved at open (§7 item 7). |
| §2 "Conflict": bounded by `lakehouse.commit_retries` | 2026-12-08, #223 | The GUC does not exist in the code; the bound is pinned at 3 (§7 item 6). |
| §2 "Release": the session owned by the executor's query context | 2026-12-08, #223 | The entry lives under `TopTransactionContext`; the transaction callback alone releases it (§7 item 2). |
| §3 "INSERT into a table without `writable 'true'`: core `0A000`" | 2026-12-08, #223 | Raised by the begin hook with core's message, because `IsForeignRelUpdatable` reports the INSERT bit for every table to keep T6 (§7 item 1). |
| §3 "schema different from the local definition → `08000` at first staging" | 2026-12-08, #223 | Names, format version and partitioning are checked; column types are not (§7 item 8, §8). |
| §4: the F1–F11 table on this page | 2026-12-08, #223 | Moved into module 05's boundary-contract table next to T6 (§6). |
| §7 item 14: a hash-ordered commit "cannot pass by the luck of one OID draw" | 2026-12-09, #225 | Same-bucket pairs iterate in insertion order and catch nothing; about 7/8 per pair, (1/8)^6 for six pairs. |
| §7 item 6: the commit bound pinned at 3, no GUC | 2026-12-09 | `lakehouse.commit_retries` (default 3) read at every append commit on both faces and by the publisher. |
| §7 item 7: `AssertCurrentSchemaId` only on overwrites | 2026-12-09 | Every commit asserts the fresh base's current schema id and the default spec id (§7 item 7's landed note). |
| §7 item 8: format version and partitioning refused in the `08000` class | 2026-12-27 | `0A000`, on every path that opens a writer (§7 item 8's note). |
| §7 item 8: a required column that the definition lacks, and `encryption.key-id`, were not checked | 2027-01-01 | `0A000`, on every path that opens a writer (§7 item 8's second note). |

## Superseded

**2026-12-13.** The fresh-session estimate was input-independent and could overfill or fragment files.

10. **The file-size rollover needs 32 MB of the writer's estimate.** A fresh
    session estimates 64 bytes per row until its first file teaches it the
    real average, so one COPY crosses the boundary only with more than
    `lakehouse.target_file_size / 64` rows at the GUC's minimum (524288 at
    32 MB); F3 pins that (530000 rows → two files in one snapshot).

**2026-12-13.** The original cost and acceptance assumptions below
used a file target as a memory budget. Group and upload limits now
control the writer independently on both packages.

| File size | *(Added 2026-12-08, §7.)* The fork honors `lakehouse.target_file_size` as the managed path does; the stock package has no such GUC and uses the writer's 128 MB default. |

15. **Above `lakehouse.direct_stage_max_size` the rows stream into the
    writer** (module 05c): one file per subtransaction run, discarded by
    subtransaction id on abort, so F2's pruning stays exact and memory is
    bounded by `lakehouse.target_file_size` to within a small constant
    instead of the row count. Below the threshold everything above is
    unchanged.
