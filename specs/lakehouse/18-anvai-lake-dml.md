# Anvai Lake DML, visibility, and customer journeys

**Design decision draft.** The product shape is sound if PostgreSQL serves operational changes and Iceberg publishes an explicit, measurable view of those changes. A single SQL interface is good UX. A single freshness promise across two transaction systems would make timeouts, conflicts, and stale reads hard for customers to reason about.

**North star.** An application inserts, updates, and deletes using familiar SQL. It can read its own changes in PostgreSQL, observe when each committed change reaches an Iceberg snapshot, and hand that snapshot to Spark, an FDW query, or another qualified consumer. Every reader sees a complete, explainable version. An operator can tell whether a change is locally durable, waiting to publish, published, or needs reconciliation. Fast local mutation, fast publication, and immediate consumer refresh are separate measurable properties.

The chosen default for newly created managed tables is v3 once the writer and managed visibility gates pass. PostgreSQL owns local transactional deltas. At publication the native writer must bind each deletion to the file version and absolute row position it validated, and commit the replacement row of an update atomically with the delete. Every reader applies the DVs named by its own Iceberg snapshot. See the [managed default and two-snapshot acceptance test](14-v3-conformance.md#managed-default-and-ownership-of-deletes).


Start with external reads and staged append. Qualify direct copy-on-write (COW) for bounded corrections. Keep frequent point changes on ordinary PostgreSQL heap tables with a transactionally recorded outbox or CDC path until the managed current-state model meets the same workload. Support deferred UPDATE and DELETE only after proving row identity, conflict handling, and recovery. This sequences the product by customer value and allows an integrated UX without making an Iceberg scan the hot path of an operational application. [Product and publication proposal](17-anvai-lake-product.md)

## Superseded

2026-12-17 · The local DELETE section said the `lakehouse.managed_v3_tombstone`
setting existed whatever the extension's version while a database below
1.34 had no ledger and refused a matched DELETE with `0A000`. The
pre-release versions collapsed to 0.1, so every install carries the ledger
and that refusal has no installable version left.

2026-12-04. Section 3c described direct external writes as "per-statement
Iceberg COW/DV commits" in a future band. [Module 05b](modules/05b-fdw-direct-writes.md)
now specifies the first band differently: opt-in append only, one catalog
commit per transaction per table at pre-commit (a literal per-statement
commit could not honor `ROLLBACK`), `UPDATE`/`DELETE` still refused, with
the F1–F11 tests it must pass. The read-only refusal in 3c stays the
contract until that band is qualified; nothing in the proposal is
implemented.

## 1. Current state and release boundaries

Opt-in enrollment binds ordinary staged INSERT to its authority and table. For the enrolled v2 append profile, a scoped fixture exercises claim, send and lookup across a local restart. A separate SQL fixture holds three PostgreSQL snapshots through catalog acceptance and checks the compatible published pin and visible append overlay for each. The COW guard rejects delete-bearing source snapshots and moved source pins. [Restart fixture](../../src/test/lakehouse/fixtures/bound-publication-restart.py) · [Managed SQL fixture](../../src/test/lakehouse/fixtures/managed-cut-sql-check.py) · [Receipt contract](modules/03a-client-receipts.md) · [Core release gates](modules/08a-core-release-gates.md)

| Capability | Current implementation | Release posture |
|---|---|---|
| External FDW | Scan of a published Iceberg snapshot, and append to a foreign table that opts in with `writable 'true'` ([module 05b](modules/05b-fdw-direct-writes.md), #223). `UPDATE` and `DELETE` are refused. *(Corrected 2026-12-22: this cell said read-only.)* | Qualify snapshot, schema, and delete profiles. A second FDW registration gives a published-view check, with no local overlay. |
| Managed staged INSERT | Captures into a WAL-backed PostgreSQL heap ledger. Admitted, enrolled v2 reads combine a compatible remote pin with visible append segments. Unbound staged scans read locally unpublished segments. | Qualify the supported enrollment, schema and reader shapes. The managed overlay currently carries insert rows. |
| Managed v3 anchor read | Ordinary TableAM SELECT and COUNT read an explicitly enrolled unpartitioned `main` snapshot with empty local membership. An applicable Puffin DV filters the base. | A moved head or visible local append requires a new visibility proof. Experimental DELETE can capture one local tombstone. v3 publication and UPDATE remain open. |
| Managed direct COW | In-memory tombstones identify physical file/row positions. UPDATE adds a replacement row. PRE-COMMIT builds an overwrite snapshot. Rows inserted in the same transaction lack an addressable mutation identity. | Restrict to a qualified single-table, delete-safe profile. File path liveness alone cannot prove correctness when another writer adds deletes to a still-live file. |
| Publisher | Scoped v2 append dispatch retains operation identity and send intent in WAL. Lookup can verify an accepted append after reply loss and restart. The legacy worker handles unbound work. | Qualify promoted-primary recovery and introduce mutation-specific target and membership proof before enabling deferred deletes. |
| Merge-on-read (MoR) | Iceberg read-side support includes position/equality delete cases and v3 DV fixtures. | A supported reader/format matrix is required. Writing DVs or reconstructing PostgreSQL MVCC from them remains separate work. |

The COW rewrite opens a physical file via `pg_datalake_rows_open_path_interruptible`, which uses `ParquetRows::open_to_copy` without a snapshot delete set. It finds the columns by field ID, as the unscoped read does ([spec 05 §4](05-types.md#4-schema-evolution-iceberg-rules-adopted-verbatim)). It filters the transaction's tombstones from that stream. A file with an already deleted row can therefore have that row copied into a replacement file. The existing old-file delete might no longer apply. This risk also exists when another writer introduces a new applicable delete while the target path remains live. Gate COW on a proven delete-free supported input and revalidate it on every attempt until rewrite reads include all applicable snapshot deletes and concurrent delete changes are handled. A delete-bearing table should fail closed when the required proof is unavailable. [TableAM scan and rewrite](../../src/backend/access/lakehouse/tableam.c) · [File-opening ABI](../../src/backend/access/lakehouse/core/pgdatalake-core/src/ffi.rs) · [Commit retry](../../src/backend/access/lakehouse/core/pgdatalake-core/src/session.rs)

### Promotion test for one managed v3 delete

The previous v2-only ancestry gate rejected the first managed SELECT at the v3 parent with `0A000`. The fork's loopback test now enrolls the parent and DV-bearing child independently. Ordinary SELECT and COUNT return the pinned FDW's four and three rows. With experimental capture disabled, at either anchor a matched DELETE returns `0A000` with zero new segments, claims, attempts or provider writes. Moving `main` returns `0A000` before manifest access. After a concurrent staged INSERT, READ COMMITTED row and COUNT cursors declared earlier still return their original results. Fresh SELECT and COUNT return `55000` because this v3 reader requires zero visible segments. [Bound TableAM fixture](../../src/test/lakehouse/fixtures/managed-v3-delete-guard.py)

For COW, the TableAM checks that physical row coordinates fit the executor CTID and that one scan can account for the row. A cursor at an earlier pin, a sorted self-join or a nested scan can produce the same CTID for another file. The executor refuses ambiguous mutations with `55000`. A durable managed delete still needs a copied locator and a retained row version for callbacks which outlive the originating portal, including deferred row triggers. [Row-addressing contract](modules/05-iceberg-mutations.md#resolving-a-physical-row-during-a-postgresql-mutation)

The published fixture supplies an independent oracle for the equal rows. At three Lakekeeper pins, Trino 484 checked the surviving rows' file paths, inherited row IDs and last-updated sequences. The fixture installed the Rust-prepared replacement DV and then enrolled the same grandchild as the managed anchor. All four readers returned `[10,20]` and count 2. Qualifying native managed publication requires the transaction and restart sequence below. [Cross-engine fixture](../../src/test/lakehouse/fixtures/embedded-reader-fdw-check.py)

Promotion to managed DELETE requires the following observations on one enrolled table through the ordinary TableAM and native publisher.

1. Put the two `20` rows in known physical positions. Give the fixture an independent oracle for each row's distinct v3 lineage ID and corresponding file/position while both project the same user values. Hold a PostgreSQL `REPEATABLE READ` transaction that reads the parent before the delete. Use one SQL statement to target one occurrence and record its certified table UUID, parent pin, data-file identity and absolute ordinal. Inspect the target and survivor independently. The value bag alone cannot reveal a vector that deleted the other equal row.
2. In the deleting transaction observe one `20`, roll back to a savepoint and observe two, then delete the same target again and commit locally. Before the publisher runs, a fresh managed reader must see one and the held PostgreSQL reader must still see two. A separate reader pinned to the Iceberg parent sees both. Open a second PostgreSQL repeatable-read transaction after local commit and before publication and keep it open.
3. Persist send intent, let the catalog accept its one commit, and drop the reply. While the local receipt is pending, read again under both held PostgreSQL snapshots and a fresh snapshot. Require counts of two, one and one, respectively. Record the compatible base pin and exact mutation membership for each. Read the parent and child independently through the FDW, native reader and a second engine. Decode the child's live vector and verify its target and absolute ordinal against the oracle. If a previous vector existed, verify the union and its replacement.
4. Attempt reclamation while the receipt is pending and the readers are open. Check that all required operation evidence is retained and repeat their reads. End the held PostgreSQL transactions, then restart the disposable server before local receipt finalization. Recover with the retained operation ID, digest, expected parent and proposed child. Require a verified receipt for exactly the original operation and child, one accepted catalog POST across the run and zero resend attempts during recovery. Invoke recovery again and assert the same receipt, one published child and one surviving `20` in a fresh session. After eligible overlay reclamation, repeat that fresh read and verify that it selects the child.
5. In a separate run, compact or concurrently modify the target between capture and publication. Require an explicit conflict with the original mutation retained for reconciliation, or proof of the same physical version before publication. Check the surviving equal row's identity as well as the row count.

## 2. Mental model

```mermaid
flowchart LR
    A[SQL transaction] --> L[PostgreSQL WAL and local visibility]
    L --> P[Publisher and durable receipt]
    P --> S[Iceberg catalog snapshot]
    S --> E[FDW or external engine after refresh]
    L --> M[Managed reader]
    S --> M
```

Three distinct boundaries matter.

1. **Command visibility.** A subsequent command in the writing transaction sees its own earlier changes under PostgreSQL command rules. Rollback to a savepoint restores the prior state, including update tombstones. Another PostgreSQL session cannot see an uncommitted staged row.
2. **Local commit.** A successful staged transaction has committed heap/WAL records under the configured durability policy. It may acknowledge without contacting the catalog. A locally visible delete can therefore hide a row from the managed reader while Spark and the FDW still see it in the last published snapshot. In the proposed staged mutation mode, a completed local delete is a durable pending operation until external publication is confirmed.
3. **Publication and consumer refresh.** An Iceberg snapshot becomes visible when its intended catalog ref advances. A fresh consumer reaching that ref sees the complete commit. A running or pinned reader can continue to see an older snapshot. Catalog success and consumer visibility have separate timestamps.

“Delta ledger” means ordinary PostgreSQL rows. It uses PostgreSQL MVCC and has no Delta Lake transaction log. Iceberg snapshots describe immutable data/delete files and their applicability. They carry neither PostgreSQL XIDs nor locks across Spark and PostgreSQL. The two histories can be paired only through a durable publication mapping. [PostgreSQL transaction isolation](https://www.postgresql.org/docs/current/transaction-iso.html) · [Iceberg snapshots](https://iceberg.apache.org/spec/#snapshots)

## 3. How deletes and updates reach Iceberg

| Encoding | Meaning and scope | Customer tradeoff |
|---|---|---|
| **Local tombstone** | An operation to hide one observed row version in the managed PostgreSQL view. Staged mutation would store it in WAL with a replacement row for UPDATE. | Fast acknowledgment and local reads. External readers see the previous published version until the mutation is published. |
| **Iceberg COW** | Rewrite touched immutable files with only surviving rows. Publish the replacement files, removed-file metadata and update after-images in one Iceberg snapshot. Preserve historical files while referenced. | Broad read compatibility and lower read amplification. A one-row change can rewrite a large file, and unrelated changes touching that file can conflict. |
| **Iceberg position deletes / v3 deletion vectors (DVs)** | Mask physical row ordinals of a specific data file. Iceberg applies sequence and partition scope. DV writes require v3 writer conformance and must preserve earlier applicable position deletions. Publish the delete representation and any replacement data together. | Less write I/O for sparse changes. Readers need format support and pay delete-application cost. Compaction must apply the correct mask and preserve supported lineage. |
| **Iceberg equality deletes** | Match specified Iceberg field IDs and values over applicable older data sequences and partition scope. An unpartitioned equality-delete spec can apply globally. | Useful when reading externally produced tables. An unconstrained key delete can affect multiple matches. Treat authoring as an interoperability feature to qualify separately. |

A file path and row ordinal identify an immutable physical row only for a specific plan and file generation. A task index or synthetic PostgreSQL TID cannot survive compaction as a logical key. DVs may be cheap to append, but the mutation cannot blindly rebase onto a new file or rely on the original still being live. Iceberg v3 lineage can help locate row versions when all writers maintain it and affected rows have lineage. That feature supplies neither key uniqueness nor distributed row locking. Older files can lack lineage. [Iceberg scan planning](https://iceberg.apache.org/spec/#scan-planning) · [Iceberg row lineage](https://iceberg.apache.org/spec/#row-lineage)

**Delete here means absent from the selected current snapshot.** Historical snapshots, tags, exported copies, PostgreSQL WAL and backups can still retain the row. A purge workflow requires its own retention policy, snapshot-expiry and object cleanup checks, and a completion receipt. A consumer pinned to an old version remains a valid historical reader until that version is retired according to policy.

### Experimental local DELETE at a v3 anchor

Extension 1.34 adds a WAL-logged ledger for one pending DELETE per
managed relation. A superuser can enable capture with
`lakehouse.managed_v3_tombstone` in a disposable session. It defaults
to off. Every install carries the ledger (the pre-release versions
collapsed to 0.1 on 2026-12-17). Before that, a database below 1.34 had the
setting and not the ledger, and a matched DELETE was refused with `0A000`
naming that version. The writer
needs an admitted read mapping and ordinary PostgreSQL DELETE
privileges. The supported target is one already-published row at the
enrolled v3 main anchor with a single unpartitioned spec. Managed SELECT
and COUNT can also consume identity-partition histories once the host
certifies the empty cut. [Evolved read admission](modules/03-managed-visibility.md#v3-evolved-partition-cut)

Supported existing Iceberg deletes are Puffin deletion vectors.
Operations that need an old row version stay gated: `DELETE RETURNING`,
and any trigger on the table.

The engine stores an operation UUID and the durable locator: immutable
binding, authority, table UUID, exact parent, data-file URI bytes, data
sequence and file-absolute position. The binding references its retained
generation. The capture conflicts with concurrent writes or a second
pending delete. A join that revisits the same target in one command
counts it once. A statement that reaches a second physical target aborts
as a unit. A concurrent or staged append and a binding transition cannot
commit over the pending tombstone. Dropping the relation discards its
pending tombstone with its capture state. A `DROP TABLE` from a
`REPEATABLE READ` transaction whose snapshot predates the tombstone's
commit fails with the ledger's foreign-key error (`23503`), table and
ledger intact, and a new transaction drops the relation. While one is
pending, every subcommand that changes what the source fingerprint
records is refused ahead of the statement (`0A000`): ADD, RENAME and
DROP COLUMN, ALTER COLUMN TYPE, SET and DROP NOT NULL, a NOT NULL
constraint added or dropped, DROP EXPRESSION, and ATTACH PARTITION,
since the fingerprint is NULL for a partition
(`pg_class.relispartition`). The change needs a fresh enrollment, which
a pending tombstone forbids. A type change made in place (a typmod
alone) changes the catalog only, and the fingerprint with it, so the
table would read as "managed capture source schema changed" until one; a
change that needs a rebuild meets this refusal before the access
method's own. ALTER COLUMN TYPE is refused whatever the target type, the
same type included: the hook would have to repeat core's conversion to
tell them apart. A default, statistics, storage or identity change
touches no fingerprinted field and is left alone, and so is SET NOT
NULL, or a NOT NULL constraint added, on a column that is already NOT
NULL. The experimental ledger is outside the append publisher's input.

Rows and COUNT honor the original statement snapshot. Later commands in
the deleting transaction and fresh sessions after commit hide one live
row at the captured coordinate. Older snapshots and pinned external
readers see the original bag. Rollback restores the original bag. A scan
verifies the locator against the certified pin and its already-loaded
deletion vector before output, including under LIMIT. COUNT also checks
the absolute coordinate in the live Parquet batches. A moved anchor or
mismatched locator fails closed. Turning capture off still honors
committed tombstones. Bound scans never run in parallel workers, and
that is why a worker never has to consult the ledger. The leader reads
the ledger on every scan of a capture-bound table, at a v2 anchor
included, at the cost of one prepared query per scan. That read is not
gated on the v3 anchor on purpose: a tombstone on a scan that is not at
one is a state to refuse (`55000`), not to serve. ANALYZE samples honor
a committed tombstone through the full row path. No fixture reaches the
drain that skips the rows between two sampled blocks: it runs only when
core's sampler skips a block, which happens only when its row target
(300 times the statistics target, 30000 by default) is below the block
count, and a managed table's block universe is capped at 1000 blocks,
so at the default target every block is taken in order.

The deleting transaction holds a share-row-exclusive lock on the
relation until it ends: `INSERT`, `DELETE` and `ANALYZE` from other
sessions wait for it, while `SELECT` reads the bag before the delete. An
append that commits after the delete is refused at its commit until the
ledger row is removed or the relation dropped, under `READ COMMITTED`
and under `REPEATABLE READ` alike. Only the capture's read-only probes
read the latest snapshot; the ledger writes run under the transaction's
own.

A committed tombstone survives a crash only once its WAL is flushed.
With `synchronous_commit` on, the default, commit returns after the
flush, which the fixture forces for the captured delete; with it off, a
crash can lose the delete as it can lose any transaction not yet
flushed. Qualify physical WAL recovery with the same extension version.
Use a disposable relation for this slice until native publication and
reclamation are implemented.

The next join is to claim this exact operation in the native send
ledger, prepare a replacement vector for the same parent and prove the
accepted child's delete membership under old and new PostgreSQL
snapshots. Add the lost-reply drill before enabling any automatic
tombstone publication.

[Mutation module](modules/05-iceberg-mutations.md#preparing-one-v3-file-deletion)
[Fixture](../../src/test/lakehouse/fixtures/managed-v3-delete-guard.py)

### 3a. Direct COW routing contract (qualified profile — implemented, boundary-tested)

The qualified single-table, delete-free profile implements the following
routing contract. An inspection of *where a row lives* — published base file
or transaction-local staged row — decides which subsystem handles it, and
correctness comes from the commit assertion, never from the inspection alone:

- **UPDATE of a published row** is a tombstone of the observed file/ordinal
  plus a staged replacement row, committed as **one overwrite snapshot at
  PRE-COMMIT** (survivors and same-transaction staged rows ride the same
  commit). The application never sees two half-applied versions.
- **Routing-by-inspection is TOCTOU-unsafe by itself.** Between observing the
  row and committing, another writer can delete or rewrite it. The protection
  is the commit requirement set (`AssertRefSnapshotId` on the observed base),
  not the pre-read: a moved base fails the commit with the conflict outcome
  below, and the concurrent external writer wins. "Check-then-post" is
  therefore implemented as *prepare-against-the-pinned-base, assert-on-commit*.
- **Zero-row mutation is a no-op.** The executor invokes the AM mutation
  callback only for rows it actually touches, so a `DELETE`/`UPDATE` matching
  zero rows produces no write entry, no catalog request, and no new snapshot.
  Boundary test T5 pins the observable outcome: rows unchanged and no new
  snapshot (the write-entry code path makes the zero-request property
  structural).
- **Mixed transactions.** A transaction may stage INSERTs and tombstone
  published rows together; one overwrite at commit contains survivors plus
  the staged rows, each row exactly once (T3 pins zero duplication). Rows
  inserted in the same transaction remain unaddressable for mutation with
  SQLSTATE `55000` — the direct COW profile reports "cannot modify a row
  inserted in this transaction" — because
  they have no published identity to tombstone yet. The same applies
  **after commit** under staged append: rows sitting in
  committed-unpublished ledger segments have no published base to
  rewrite, so a direct UPDATE/DELETE refuses with `55000` ("cannot modify
  a row that is not published yet", with the hint to run
  `lakehouse.publish_staged` and retry) until the publisher drains — the "delete a
  pending insert" journey of §4, committed-transaction flavor (T9 pins
  it). On a staged table the overwrite also moves the base its reads
  start from: [doc 15 §3.6](15-staged-writes-and-caching.md#36-update-delete-and-merge-on-a-staged-table-2026-12-26).
- **Error-code table** (pinned; fixtures assert SQLSTATE exactly):

| Outcome | SQLSTATE | Meaning |
|---|---|---|
| Unsupported mutation profile | `0A000` | delete-bearing source snapshot; `SELECT … FOR UPDATE` (M3); two-phase prepare with pending writes; a lake table with a column that the managed table does not declare ([module 03](modules/03-managed-visibility.md#changes-need-every-column)) |
| Unaddressable row | `55000` | row produced by this transaction's INSERT (no published identity yet); tid outside the pinned snapshot's tasks |
| Commit base moved / concurrent external writer won | `40001` | assert-ref conflict before acknowledgment; nothing of the transaction is in a catalog; standard PostgreSQL retry guidance applies |
| Lake ahead of the table's published base | `55000` | a staged table whose Iceberg table has a commit that the base does not know (another engine's, or one whose local half was lost); a retry does not help, `lakehouse.publish_staged` or `lakehouse.adopt_base` does |
| The same, after another table of the transaction was committed | `40003` | the error names the tables that stay committed; repeating the transaction would apply its changes to them twice ([spec 07 §2](07-transactions.md)) |
| Ambiguous remote commit | `40003` | catalog state unknown (lost/ambiguous reply); recovery is lookup-only and never re-appends |

  Boundary fixture: `src/test/lakehouse/fixtures/cow-boundary-check.py`
  (T1 happy path with old-snapshot read-back, T3 mixed transaction, T5
  zero-row no-op, T7 savepoint rollback, T8 delete-bearing refusal);
  concurrent-conflict and neighboring-delete-resurrection controls remain in
  `cow-delete-guard.sh`. [TableAM write callbacks](../../src/backend/access/lakehouse/tableam.c) · [Overwrite commit ABI](../../src/backend/access/lakehouse/core/pgdatalake-core/src/ffi.rs)

### 3b. Operations: fragmentation and maintenance (explicit caveat)

Every COW mutation rewrites each file it touches. Mutation volume therefore
grows dead bytes, file counts and small-file debt in the Iceberg layout even
though **reads stay exactly correct** (the cut plus delete resolution yields
identical rows at every pin). This is an **administration concern, not an
accuracy or capability limitation** — the same trade every delete-capable
database makes (heap bloat → vacuum; here: rewrite debt → compaction).
Operator guidance until `lakehouse.optimize` / compaction lands (M4,
[spec 08](08-maintenance.md)):

- batch point mutations; avoid single-row COW in hot loops (use ordinary
  heap + outbox for highly mutable state, §5);
- watch file counts and rewritten-bytes in the publication metrics (§6,
  "small-file debt" is already a per-profile metric);
- plan a post-migration compaction pass when the workload's mutation phase
  ends. Historical snapshots retain the pre-rewrite files until snapshot
  expiry retires them.

### 3c. External FDW writes: fail-closed by construction

The FDW registers scan routines only — no `PlanForeignModify` /
`ExecForeignInsert/Update/Delete` — so writes to external Iceberg foreign
tables are refused by core PostgreSQL with `0A000` ("cannot insert into
foreign table" and the analogous update/delete errors) before any catalog
request. That refusal is the contract for this profile, with a named
fail-closed control (boundary test T6). Direct external writes (no
publication coalescing; one catalog commit per transaction per table) are a
separately gated future band — [module 05](modules/05-iceberg-mutations.md);
the proposed append-only band and its test matrix are specified in
[module 05b](modules/05b-fdw-direct-writes.md) (proposal, not implemented).

*(Superseded 2026-12-08 — [module 05b](modules/05b-fdw-direct-writes.md),
implemented: a foreign table with `OPTIONS (writable 'true')` takes `INSERT`
and `COPY FROM`; its rows are staged for the transaction and committed as ONE
append snapshot per table at `XACT_EVENT_PRE_COMMIT` by the writer's own
commit, asserting the table UUID and `AssertRefSnapshotId(main, base)`. Every
table without the option keeps the refusal above exactly (T6), and on every
table `UPDATE`, `DELETE`, `TRUNCATE` and `MERGE` stay refused; on a writable
table `ON CONFLICT`, `RETURNING` a system column, a time-travel pin and
two-phase commit are refused `0A000` before any request. The F1–F11 rows in
[module 05](modules/05-iceberg-mutations.md#boundary-contracts-qualified-cow-profile--implemented)
qualify the band.)*

## 4. Customer journeys and thought experiments

| Journey | Expected experience | Advantage and cost |
|---|---|---|
| **Read a Spark table from PostgreSQL.** An analyst attaches an existing table, queries it, then pins the same snapshot in both systems. | Both return the same row values after applying schema projection and deletes. After Spark publishes a new snapshot, a new supported current read can see it. Pinned reads stay stable. | Easy pilot with existing catalog and credentials. Freshness depends on the consumer's refresh policy. |
| **Ingest an event and run ELT.** An app inserts and commits. A downstream job waits for a specific publication receipt. | The app can see the committed row locally. Before publication the FDW reads the old published version. After verified publication the job can read the receipt's snapshot or refresh current metadata. A timeout returns a retryable wait outcome tied to the same receipt. | Predictable local latency, volume coalescing and an explicit downstream trigger. Operational monitoring must cover backlog and consumer refresh. |
| **Correct a published value.** Starting at `S0` with `id=7, status='open'`, change status to `closed`. | A successful direct COW commit produces `S1` with exactly one row at the new value. The old value stays readable at `S0`. A future staged lane may return `closed` locally while external readers still see `open` at `S0`. A staged UPDATE must publish the deletion and replacement together. | Direct COW gives immediate catalog publication on success, with file rewrites on the hot path. Staging improves app latency and shifts conflict recovery to the publisher. |
| **Delete a pending insert.** INSERT then DELETE in one SQL transaction, or delete a committed local insert before publish. | Same-transaction cancellation removes the insert from publication. For a previously committed insert, preserve local MVCC history. Coalesce the changes only when both are in the same safe publication cut and neither already has a published version. A savepoint rollback restores the matching versions. | Avoids publishing transient state. Requires a durable local row identity and ordered operations. Until supported, reject this managed mutation explicitly. |
| **Spark compacts a file while PostgreSQL updates it.** The observed file path and ordinal change. | Direct COW validates the observed version and either proves a safe retry or fails with a conflict and asks the application to retry the transaction. Deferred DML requires a single writer authority or a qualified version-aware reconciliation policy. | Prevents mutating the wrong row. Conflicting external writers constrain the initial managed offering. |
| **Another engine deletes a neighboring row without rewriting the file.** PostgreSQL rewrites the same file to delete a different row. | The new snapshot contains neither row. The rewrite consumes the applicable delete set from its pinned input and detects any changed covering deletes before commit. A stale rewrite aborts when it cannot prove equivalence. | Prevents resurrection even when the data path is still live. Commit validation includes delete state as well as data files. |
| **The catalog commits but the reply is lost.** The worker restarts before its ledger update. | There is one remote operation. Recovery finds it by durable operation ID, records the verified snapshot, and avoids publishing the rows again. Managed and external readers each return exact results for their advertised snapshot. | Durable outbox semantics let the application continue. Unknown outcomes may require operator reconciliation when recognition is impossible. |
| **A multi-table app transaction commits locally.** Iceberg publishes events before their dimensions. | PostgreSQL can read its local transaction atomically. External consumers receive a per-table publication status and can wait for an explicit exported set of snapshot IDs. | Coordinated handoff offers consistency for batch consumers. Arbitrary external “latest” queries can see different table cuts. Multi-table catalog atomicity needs its own certified feature. |

## 5. Read rules, MVCC and conflict handling

### One view per supported read mode

- **Published view.** Resolve UUID, ref and snapshot at execution or honor an explicit snapshot. Serve Iceberg files and deletes only. Native time travel and the stock snapshot option should resolve to this view. Named refs may move. An execution already pinned to a snapshot stays pinned across scans, parallel workers and rescans.
- **Managed current view.** Pair one PostgreSQL snapshot with a compatible published Iceberg base. Read the base with applicable deletes, apply PG-visible pending mutations absent from that base, then apply changes visible to the current command. Use exact operation membership, not a blanket `published` boolean, a timestamp, or a high-water segment ID. Sequences can be allocated out of commit order. A watermark is usable only if its publication prefix and no-holes invariant are proven.
- **Compatible cut.** If that Iceberg base contains a managed operation newer than the PostgreSQL snapshot, use a compatible retained base and reconcile its overlay. If the engine cannot prove such a cut, decline or raise a documented consistency error. Do not combine independent “latest” fetches. A remote snapshot can include external writes outside PostgreSQL MVCC. Define their visibility at the chosen remote pin.

| Remote base contains operation? | Local ledger status | Managed read rule for a PG-visible committed operation |
|---|---|---|
| No | Pending | Apply local overlay once. |
| No | Published in a newer snapshot | Apply the retained overlay once for this older base. |
| Yes | Pending after lost response | Use published effect and suppress the duplicate overlay. |
| Yes | Published | Use published effect and suppress the duplicate overlay. |

An expired or rolled-back ref can make ancestry alone insufficient. Retain operation membership and ledger history for supported pins, or fail explicitly when proof is unavailable. An older explicit Iceberg snapshot remains a published-only historical view. No PostgreSQL overlay or COUNT shortcut may change it. Tie ledger pruning to retained read cuts, snapshot retention, and recovery state.

### Supported isolation and retry policy

- **Read Committed.** Qualify a fresh compatible cut per statement and the same paired cut for repeated accesses within that statement. Verify command IDs, nested savepoints, RLS, and read-your-writes for each supported operation.
- **Repeatable Read.** Require a transaction-scoped remote pin paired with the PostgreSQL snapshot. Retain files and ledger membership for the pin. Certify this before offering RR on mixed local/remote reads. Until then declare the unsupported combinations explicitly.
- **Serializable and locking.** PostgreSQL SSI cannot see dependencies created by independent Spark writers. A stronger lane requires coordinated authority and a separately proven contract. Row locking, uniqueness, `ON CONFLICT`, foreign keys, arbitrary MERGE and two-phase commit each get separate support status. Ordinary Postgres heap remains the path for application state needing those guarantees.
- **Optimistic direct writes.** Bind to the original UUID/ref, expected schema/spec and observed row/file version. Guard against competing file rewrites, changed applicable delete sets, and matching phantoms when predicate-level semantics are advertised. Start with observed-row semantics and reject operations implying a stronger guarantee until validated. Rebase compatible appends. For a changed or ambiguously retargeted mutation, return a conflict before successful acknowledgment. Never replay a bulk predicate against newly arrived rows as an invisible retry.
- **Durable deferred writes.** Local SQL success cannot later turn into a synchronous transaction abort. Stage UPDATE and DELETE only for supported, versioned targets under a catalog-enforced writer policy or equivalent coordination. A PostgreSQL advisory lock alone cannot fence Spark. Retain unresolved changes, expose their state, and define operator reconciliation without silently discarding acknowledged data. Support stable row identity and expected predecessor versions. A replacement row, delete intent, and outbox record must be committed atomically inside PostgreSQL.

For highly mutable state the preferred early journey is ordinary heap DML plus an outbox committed in the same transaction. Publish an append-only change stream first. A downstream current-state table then needs a qualified apply process for updates and deletes. The same product can provide a managed current-state TableAM later when its correctness and latency surpass that baseline for a measured workload.

## 6. UX and operating contract

Keep the distinction visible through DDL, inspection and client outcomes.

- Offer a table-level choice of **direct publication** or **staged append** with documented operation support. An explicit mode change drains or reconciles outstanding work and checks the bound UUID/ref, schema and version before reopening writes. A session setting must not silently alter a table's consistency contract.
- Give applications a durable receipt for a committed publication unit. Expose its state, oldest pending age, and resulting snapshot or error. A blocking wait uses a bounded timeout and can resume by receipt. Distinguish no change, queued, published, conflict and unknown outcome. An opt-in API can return or look up receipts without redefining PostgreSQL's generic COMMIT response.
- Show the selected Iceberg snapshot and local overlay presence in diagnostics. Apply the same visibility rules to aggregates, indexes, scans, and EXPLAIN. Do not optimize a count with pending deletes, update pairs, or ambiguous publication membership unless it can prove the exact result.
- Document a degraded behavior. The locally durable write contract can survive a catalog outage within bounded disk and WAL limits. A table with an existing remote base requires access to a proven compatible cached base to serve a complete managed read offline. Otherwise report which dependency is unavailable. Warn before queue saturation and apply configured backpressure.
- Publish per-profile limits. Report staging acknowledgment, oldest pending age, catalog lag, consumer lag, mutation conflict/retry rates, write amplification, read amplification, and small-file debt. Use the size/age scheduling targets in [the publication spec](17-anvai-lake-product.md#4-publication-by-size-or-age). Latency applies to a documented load and availability profile.

## 7. Milestones and gates

| Gate | Ship when | Red tests and measured smoke |
|---|---|---|
| **M1 read qualification** | Published FDW and qualified managed published view agree, with clear profile and delete support. | Spark writes append and delete snapshots. Verify equal row digests and time travel on PostgreSQL and a second engine. Measure attach time, first-row time, bytes and delete cost. |
| **M2 append and COW qualification** | Local staged INSERT serves a complete paired current view. Direct COW handles a declared safe input profile, with unsupported mutations rejected. | Reproduce staged scan omission after publication, old-base/new-ledger and new-base/old-ledger races, two appends, direct update/delete, and neighboring-delete resurrection. Verify exact pinned rows and no visible partial update. Measure local acknowledgment and file rewrite volume. |
| **M3 publication and MVCC** | Durable publication claims, prepared-plan freshness, recovery, explicit pin lifetimes, and size/age scheduler work together. Qualify direct write and staged append by catalog. | Fault before and after catalog CAS, then restart. Exercise same-count delete changes, nested rollback and two-session reads under each claimed isolation level. Run 20s and 60s profiles at sparse, steady, burst and recovery load. Measure p50/p95 lag where sampled, pending age, WAL, and conflict rate. |
| **M4 selective mutations** | Proven demand and resource budgets justify narrow deferred UPDATE/DELETE or DV writing. Contend with only coordinated writers initially. Keep fast fallback to heap/outbox. | Exercise key changes, delete before publish, repeated update, compaction during pending mutation, same-key conflict, retired snapshots and v3 lineage across independent readers. Compare COW and MoR for the same logical workload. Measure GETs, files and bytes rewritten, delete amplification and application p95. |
| **M5 wider write interoperability** | Qualify additional catalog profiles, and only advertise multi-writer or multi-table behavior covered by the contract. | Test independent writers, migration, credential rotation, conflict/recovery, and coordinated snapshot-set handoff with each advertised engine. Require exact rows and lag receipts for supported profiles. |

For each gate, write the failure test first and check SQL-level exact rows against an independent oracle. Use deterministic catalog barriers for races and replay. After each milestone, smoke a clean install and upgrade, then retain candidate SHA, engine and catalog versions, input snapshots, expected result hashes, logs and raw measurement distributions. Include a fail-closed control for every unsupported profile. [TDD and smoke receipt protocol](10-testing.md#milestone-tdd-and-smoke-receipts)
