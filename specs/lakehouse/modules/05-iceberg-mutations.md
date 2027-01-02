# Anvai Lake direct Iceberg mutations

**Read** [shared contracts](00-integration-contracts.md) and [delete encodings](../18-anvai-lake-dml.md#3-how-deletes-and-updates-reach-iceberg). **Own** `writer.rs`, `snapshot_write.rs`, writer-side FFI and direct COW orchestration extracted from the write path in `tableam.c`. Do not modify local staged-read visibility or define a second publisher. Use the same writer for publisher appends.

## Implementation

1. Separate append from rewrite. Verify table UUID/ref, accepted schema/spec/version, and writer profile before output. *(Amended 2026-12-09: the session open also requires every written column's local type to equal the table's current field type — the data file carries the local type under the table's field id, and a different type is a file Iceberg may refuse to read. Refused before any output on both write faces and in the publisher's publish; a table whose staged rows were defined with other types keeps its segments unpublished, with the refusal in the server log, until its definition matches. *(Amended 2026-12-09: every commit — appends and the publisher's included — asserts the fresh base's current schema id and the default spec id the files were written for, and appends retry a requirement conflict up to `lakehouse.commit_retries` times after the first attempt, default 3.)* *(Amended 2026-12-26: except an append to a managed table with a published base, which succeeds only as a child of that base, [doc 15 §3.6](../15-staged-writes-and-caching.md#36-update-delete-and-merge-on-a-staged-table-2026-12-26).)* The one definition `IMPORT FOREIGN SCHEMA` produces that the rule refuses is a `fixed(n)` field, imported as `bytea` (`binary`): the writer emits BYTE_ARRAY, which a fixed-length field may not accept, so such a table is read-only for appends until the writer emits fixed-length arrays.)* Use immutable file names and produce descriptors from completed writer metrics. Retry create-only object uploads using explicit operation evidence when supported.
2. First deliver a fail-closed delete-bearing COW guard, including when the base changes before retry. For supported rewrites, read live rows from the pinned file using the reader's applicable delete set and physical ordinals. Apply local tombstones to those ordinals. An UPDATE's after-image and removal of the old version commit together.
3. For the initial safe profile, use exact expected-base CAS for mutation. Introduce rebase only after proving target paths, schema/spec and their applicable delete sets have not changed. Never replay a user predicate on new rows as an invisible retry. Preserve compatible append manifests and historical files. Do not mark objects published before the catalog verifies the commit.
4. Defer authored position/equality deletes, DV writes, staged updates and distributed row locking behind independent profile tests. Reuse the shared remote commit outcome protocol. Unknown direct completion is surfaced for reconciliation.

## Independent test package

The first guard refuses the whole source snapshot when the scan plan contains delete work. A concurrent change to the source pin aborts the overwrite, including changes that preserve the target data path. The CI interop smoke exercises both rules through SQL and rereads the result in Trino. [Fixture](../../../src/test/lakehouse/fixtures/cow-delete-guard.sh)

- Existing deleted row plus a separate target delete, then a change to the file's delete set with its data path still live. Use `cow-delete-safe`. Verify no resurrection and no change after a declined rewrite.
- Two writes touching the same file, independent-file changes, abort after upload, table replacement and compatible append retry. Check exact historical and current row IDs with an independent reader.
- Width/churn canaries report files/bytes rewritten, retained manifests and logical rows affected. Any future DV writer needs explicit lineage, maintenance, and cross-engine decode gates.

### Boundary contracts (qualified COW profile — implemented)

The routing contract, error-code table and the operations/fragmentation
caveat live in [spec 18 §3a–§3c](../18-anvai-lake-dml.md#3a-direct-cow-routing-contract-qualified-profile--implemented-boundary-tested).
The boundary fixture pins them through SQL, with PyIceberg as the independent
reference (2027-01-02; before that it was Trino): [cow-boundary-check.py](../../../src/test/lakehouse/fixtures/cow-boundary-check.py)

| # | Case | Asserts |
|---|---|---|
| T1 | managed DELETE/UPDATE of published rows, no concurrency | exact read-back; one overwrite; PyIceberg agrees at the new and at the older snapshot; a foreign table pinned to the older one still returns the original rows |
| T3 | mixed transaction: staged INSERTs + tombstoned published row | one overwrite at commit; every row exactly once; control: mutating a same-transaction row → `55000` |
| T5 | zero-row DELETE/UPDATE | nothing committed, rows unchanged |
| T6 | FDW write-refusal control | INSERT/UPDATE/DELETE on an external foreign table → core `0A000`, nothing committed |
| T7 | savepoint rollback of a COW mutation | row restored, no tombstone residue, nothing committed; a change made before the savepoint is committed alone |
| T8 | delete-bearing snapshot refusal | `0A000` before any rewrite request, nothing committed |
| T9 | committed-unpublished rows (staged append) | direct UPDATE/DELETE refuses `55000` ("cannot modify a row that is not published yet") until the publisher drains |
| T10 | a file that stores a string column without marking it as text | the rows that stay keep their text. If the bytes are no text, or the column is stored as numbers, each change fails ([spec 05 §2](../05-types.md#2-precision-rules)); same snapshot, files and rows; the session, a savepoint and the other files go on. [cow-stored-type-check.py](../../../src/test/lakehouse/fixtures/cow-stored-type-check.py), on the fork and on stock 19 |
| T11 | a file from before a column was dropped and another added under its name, before an added column, or before a rename | the rows that stay have the values that a read gives: `NULL`, not those of the dropped column. What the read refuses changes nothing. [cow-field-id-check.py](../../../src/test/lakehouse/fixtures/cow-field-id-check.py), on the fork and on stock 19 |
| T12 | a file of another engine with values that the declared type rounds, pads or cannot hold | the rows that stay keep the stored value, read from the new files. A value or a stored type that the column cannot hold fails the change; same snapshot and files. [cow-copied-values-check.py](../../../src/test/lakehouse/fixtures/cow-copied-values-check.py), on the fork and on stock 19 |

Concurrent-conflict (`40001`) and neighboring-delete-resurrection controls
remain in [cow-delete-guard.sh](../../../src/test/lakehouse/fixtures/cow-delete-guard.sh).

The FDW's direct-append band ([module 05b](05b-fdw-direct-writes.md), landed
2026-12-08) is qualified by F1–F11, next to the T6 control it leaves
unchanged. They run in
[fdw-direct-write-check.py](../../../src/test/lakehouse/fixtures/fdw-direct-write-check.py)
on the fork build and, with `--stock`, on the stock PG19 package.

| # | Case | Asserts |
|---|---|---|
| F1 | `INSERT` then `COMMIT`, no concurrency | exact read-back through the FDW; pyarrow reads the same rows from the committed file; a foreign table pinned to the older snapshot still returns the original rows; one append snapshot, one file set |
| F2 | `INSERT` then `ROLLBACK`; `INSERT` in a savepoint then `ROLLBACK TO` | no new snapshot; the committed append excludes the rolled-back rows; no object referenced by any snapshot (rows are staged C-side: an aborted transaction uploads nothing) *(amended 2026-12-10: true below `lakehouse.direct_stage_max_size`; a streamed append (module 05c) uploads a file per subtransaction run before the commit, and an aborted transaction leaves those files as orphans — B2)* |
| F3 | `COPY FROM` across a batch boundary and a file-size boundary | one append snapshot each; rows exact; files respect the target file size; inserted counts match |
| F4 | Concurrent writer moves `main` (compatible append) | rebased and committed once (an append to a managed table with a published base: `40001` at once); a non-rebaseable change is `40001` with no partial state after `1 + lakehouse.commit_retries` attempts (default 3; 1 → two, 0 → one) |
| F5 | `statement_timeout` while the writer opens the table, during a one-row and a multi-batch `COPY` | no snapshot; the next transaction stages and commits normally |
| F6 | Permissions | a role without `INSERT` is refused by core; a role's own `INSERT` has no mapping to stage with; an auto-updatable definer view stages with the VIEW OWNER's mapping; the same view reads back under the same identity; a second role's rows in the same transaction are refused `55000` |
| F7 | Every refusal in §3 of module 05b | the stated SQLSTATE, before any staging or catalog request; a NaN float is refused `0A000` at the commit with no request; `COPY` into a non-writable table is refused like `INSERT`; a column whose type differs from the Iceberg table's is refused `08000` at the first staged row with both types named (the managed cow path pins the same refusal); a table of format version 3 whose metadata decodes, or a partitioned one, is refused `0A000` on the insert, `COPY`, managed cow, publish and `rewrite_data_files` paths with nothing written *(added 2026-12-27)* |
| F8 | Lost catalog reply after acceptance | `40003`-class reported; reconciliation shows exactly one snapshot; the retry does not duplicate |
| F9 | Packaging | unmodified PostgreSQL 19 PGXS build and the fork build both compile and link; `pg_dump`/restore of a writable table round-trips the option and no secret; the T6 control still passes on a non-writable table |
| F10 | Two writable tables in one transaction, second commit fails | the first table's snapshot is committed (spec 07 §4's documented boundary for independent commit systems); reported with the table names for repair; the order is first-write order across six pairs of tables, and a failure at the first table commits nothing |
| F11 | Fragmentation canary | files and bytes produced per single-row transaction reported to the operator; the product doc's cost statement holds (five single-row transactions: five snapshots, five 927-byte data files, ten metadata objects) |

The bounded-staging band ([module 05c](05c-fdw-bounded-staging.md), landed
2026-12-10) is qualified by B1–B7 and B9–B11 in the same fixture (B8 is
the mutation list, recorded in #239's body).

| # | Case | Asserts |
|---|---|---|
| B1 | `COPY` of 200000 rows with `lakehouse.direct_stage_max_size = '1MB'`, the entry's contexts queried inside the transaction | the rows context is gone and the entry's own context stays under the threshold (512 kB observed); one snapshot; every row in the committed file (pyarrow) and in the read-back |
| B2 | streamed rows, `ROLLBACK` | no snapshot; the uploaded file is an orphan; no row |
| B3 | streamed rows, `ROLLBACK TO` a savepoint | the committed snapshot holds the first and third statements only (six rows); exactly one uploaded file — the savepoint's, two rows — is unreferenced |
| B4 | a released savepoint | `RELEASE` then `ROLLBACK TO` a later savepoint keeps the released rows and drops the later ones; a rollback to a savepoint taken before a released one drops its rows too, leaving nothing to commit |
| B5 | every streamed row rolled back | the pending count is zero: no snapshot and no request, with and without an uploaded orphan |
| B6 | below the threshold | the entry's rows context holds the staged rows; F2's one-file-across-a-savepoint case pins the staged commit |
| B7 | streamed, three subtransaction runs below the file target (top, savepoint, top after `RELEASE`) | one snapshot, three data files, all referenced, 30000 rows |
| B9 | 100000 one-kilobyte rows with `lakehouse.target_file_size = 32768`, streamed | four files (32875, 32864, 32864, 1397 rows), each within the target in JSON bytes — the estimate (64 bytes a row) would make one file; the stock package, without the GUC, skips the case |
| B10 | a switch that fails catchably | the switch is all or nothing: a wide `INSERT` that crosses a 16 kB threshold and then hits the codec's NaN refusal, inside a PL/pgSQL `EXCEPTION` block, lands only the row after the block; the same failure inside a savepoint that is rolled back lands the outer rows once (the failed switch's uploaded file is an orphan) and the savepoint's rows never — with the streamed flag set after the loop, rolled-back rows committed and the outer rows twice |
| B11 | a switch whose first push fails on an outer row | an outer row the codec refuses (a NaN staged below the threshold, rendered for the first time by the switch an inner statement triggers) comes back loudly at `COMMIT` after the inner statement recovers — the transaction aborts, no request, no row — where a switch that stayed streamed would have committed without the outer rows; the control without the NaN commits every row once |

### Resolving a physical row during a PostgreSQL mutation

The TableAM carries an executor `ctid` between its scan and the DELETE or UPDATE callback. For an addressable base row, it encodes the task number and the **file-absolute** position from the visible batch (`start_abs + live_idx[k]`). The block-number field must fit below PostgreSQL's reserved block and the offset must round-trip through the 11-bit layout. The virtual offsets 1–2048 remain addressable on small-block builds, including offset 1025 on a 4 KiB server. At an 8 KiB block size, positions 0 through 4,194,303 fit for task 0. Position 4,194,304 remains readable and gets the marker `(4294967295,1)`. Both mutation callbacks reject that marker with `55000` before looking up a task. Several unaddressable rows can have this marker. A row that is not published yet has the marker `(4294967295,2)`. *(Superseded 2026-12-26: it was `(4294967295,0)`, which PostgreSQL takes for no `ctid` at all: `WHERE CURRENT OF` on such a row failed an assertion.)*

Copy-on-write resolves the decoded coordinates in the live scan. One lookup returns the table UUID, selected snapshot, file path, data sequence, absolute position, record count and file size. The path belongs to the scan session. The lookup reads in-memory plan metadata. The COW path still checks for a delete-free scan and checks the write session against the selected scan before recording the tombstone.

The TableAM tracks the relation and the lifetime of the executor that could still supply the CTID. A sort can retain an earlier scan's CTID after its descriptor closes. A nested executor or another open cursor can also scan the same relation. Once an independent SPI statement finishes, its scan history must cease to affect the next statement. A mutation callback that cannot identify one originating scan refuses with `55000`. The rollback-only COW fixture holds a cursor across a pin change, exercises a merge self-join with two sorted inputs, and runs nested scans through success and subtransaction abort. A single-scan control can delete or update the intended occurrence after the competing portal closes. [Scan-origin fixture](../../../src/test/lakehouse/fixtures/managed-scan-origin-check.py)

The scan record lasts for the execution scope it tracks. A deferred row trigger may request an old row version after that portal ends and another statement has opened the relation. Qualifying this case requires retaining the original row or its proven identity across the delay. Durable managed DELETE must also copy the data-file URI and store the binding generation, table UUID, parent snapshot, data sequence and absolute position with the tombstone in the same PostgreSQL transaction. A later scan's task index or CTID cannot identify that row. [Managed DELETE promotion test](../18-anvai-lake-dml.md#promotion-test-for-one-managed-v3-delete)

### Preparing one v3 file deletion

A trusted executor captures a table UUID, the exact main snapshot, an immutable data-file URI, its data sequence number, and absolute physical row positions. SQL values and temporary PostgreSQL TIDs cannot identify an Iceberg row across snapshots. The caller must already have established that each position belongs to a row visible and authorized for the mutation. The in-process Rust entry point is `managed_delete::prepare_file_deletion`. A read enrollment provides its only provider access.

1. Resolve the enrolled table once. Require v3, the captured UUID, the current main pin and its recorded schema ID matching the current schema. Plan that exact snapshot through the shared reader. Both the default spec and the target manifest spec must exist in the table metadata. The file must occur in its live inventory at the captured sequence. A retained older pin or moved target requires new conflict handling by the caller.
2. Accept an unpartitioned target and 1–65,536 distinct new positions within the manifest record count. This bound applies to new positions in one call. The initial profile refuses a parent with Parquet position or equality delete files. Those files need additional visibility and retirement proofs. The shared published reader continues to handle its existing read profiles.
3. Read only the target’s prior vector, when present, using its validated manifest range. Check the referenced file, partition, sequence, position bounds, cardinality and checksum. A position already deleted at the parent is a conflict. Union old and new file positions, preserving other blobs in the old container. The returned superseded selector identifies one old manifest entry by URI, offset and size. Refuse a second live descriptor claiming any of the same container bytes before opening the object.
4. Return local Puffin bytes, exact blob range and cardinality, table UUID, parent snapshot, schema ID and file/spec identities. The existing scoped limits are 4 MiB for the encoded footer and 16 MiB for a DV blob. Bound the manifest inventory and retained masks separately when sizing a future publisher. A successful preparation performs zero provider writes. Cancelling a held manifest request returns the native interrupted-read error and yields no material.

The qualification fixture prepares a replacement at the child. In file B, position 1 already hides `30`; position 0 hides one `20`. The other `20` in file A survives. The pinned FDW and native Rust stream returned the same user rows and counts at all three pins. Trino 484 verified that the surviving `20` has row ID 1 in file A and last-updated sequence 1. The removed `20` had row ID 2 in file B. The Python fixture issued the catalog commit. The fork's managed TableAM then read the same grandchild as its enrollment anchor and also returned `[10,20]` and count 2. A managed publisher still needs a WAL-retained exact proposal, an atomic manifest change retiring only the superseded entry, the appropriate catalog requirements, and receipt verification after a lost reply. Compare current schema/spec as well as ref and table identity at commit. A metadata-only change can leave the parent snapshot ID unchanged. Object locations must obey Iceberg immutability.

### Future bands

- **DV write (slice V3)** — [spec 14 §3](../14-v3-conformance.md): Rust
  managed mutation capture, v3 manifests and row lineage, `write_mode=merge_on_read`
  plumbing, cross-engine decode gates. The reader side (V1) is landed, so a
  DV-writing table is readable before it is writable by us.
- **FDW external writes** — per-statement direct Iceberg COW/DV commits
  without publication coalescing; changes the FDW's read-only-by-
  construction posture and the stock package surface, so it carries its own
  packaging gates ([06-sql-and-packaging](06-sql-and-packaging.md)).
  *(Append band landed 2026-12-08 as [module 05b](05b-fdw-direct-writes.md):
  opt-in per table, one commit per transaction per table, qualified on both
  packages; shared-writer COW/DV stays a future band.)*
- **Compaction / optimize (M4)** — reclaims the COW fragmentation that
  [spec 18 §3b](../18-anvai-lake-dml.md#3b-operations-fragmentation-and-maintenance-explicit-caveat)
  documents; until then the caveat binds operators, not correctness.
