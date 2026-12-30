# 15 — Staged Writes (Delta + WAL Durability), Background Compaction, and Caching

*(2026-11-20. Status update 2026-11-23: the staged-delta capture layer,
its WAL-durable intent/receipt ledger and the one-shot native dispatch
are IMPLEMENTED (extensions 1.4→1.19; see [PROGRESS.md](PROGRESS.md) M2
track and the per-slice status in
[modules/04a](modules/04a-publisher-recovery.md) /
[modules/04b](modules/04b-scoped-send-admission.md)). The background
compaction/publish thread and the read caching tier below remain
design-only (M4/M5). The §7.0 status table is the 2026-11-20 snapshot,
kept for design context.)*

*(Motivation: M2's per-transaction COW commit
forces every UPDATE/DELETE to rewrite base files synchronously and every
commit to make remote PUTs — correct, but it caps write throughput,
manufactures small files, and pins commit latency to the cloud RTT.
This doc specifies a durable staged-delta layer between PG commits and
Iceberg commits, a background compaction/publish thread, and a read
caching tier — deliberately exploiting Postgres' stability (WAL
machinery, crash recovery, physical replication, buffer management)
instead of rebuilding it in the storage layer.)*

## 1. Problem statement and goals

Today (docs 06 §3, 07 §2): each committing transaction pushes its staged
rows and COW rewrites to object storage, builds a snapshot, and commits
to the REST catalog **synchronously inside PRE_COMMIT**. Consequences:

| # | Symptom | Root cause |
|---|---|---|
| P1 | Small-file proliferation | one file-set per transaction (doc 08 small-file trigger already fires at n_inserted_batches ratio 0.5) |
| P2 | Write latency = cloud latency | S3 PUT + manifest/list write + REST commitTable in every commit |
| P3 | Write amplification | every UPDATE/DELETE rewrites its base file (COW), even for single-row DML |
| P4 | Bursty PUT volume | concurrent backends PUT independently; no coalescing |
| P5 | Cold reads | every scan GETs metadata + parquet bytes; nothing exploits temporal locality |

**Goals.** G1: commit latency decoupled from remote publish (bounded,
measurable). G2: durable through PG crash (WAL-grade: committed DML is
never lost or half-visible). G3: coalesced, size-bounded file emission
(small-file problem prevented, not just repaired). G4: reads merge
unpublished deltas correctly — never misread (doc 14's governing
principle applies to the delta layer too). G5: other engines' visibility
lag is explicit and operator-controlled, never silent-forever. G6:
caching layers that are safe *because of* Iceberg immutability, with no
invalidation-on-write machinery at all.

**Non-goals.** Cross-engine concurrent delta visibility (publish closes
the gap); transactional guarantees beyond PG's own for the delta;
replacing PG WAL for PG-native objects; write path for external tables
(unchanged: FDW reads only).

## 2. Architecture overview

Four cooperating pieces, layered so each is independently shippable:

```
         ┌────────────────────────────────────────────────────┐
SQL DML →│ A. Staged-delta layer (per-table durable delta)    │  ← PG commit is
commit → │    WAL-logged via a custom resource manager        │    now fsync-WAL
         ├────────────────────────────────────────────────────┤    cheap + local
         │ B. Publisher thread (dynamic bgworker, per table)  │  → Iceberg:
         │    coalesces deltas → files/DVs → REST commitTable │    async, batched
         ├────────────────────────────────────────────────────┤
         │ C. Compaction thread (doc 08 lakehouse.optimize    │  → rewrite-based
         │    exec mode, run as a service)                    │    maintenance
         ├────────────────────────────────────────────────────┤
reads →  │ D. Read path: buffer cache → local block cache →   │  ← immutable-
         │    object store (existing scan pipeline)           │    path caching
         └────────────────────────────────────────────────────┘
```

A is the foundation; B depends on A; C is doc 08's already-designed
optimizer running continuously instead of on-demand; D is additive.

**Commit → visibility timeline (staged INSERT mode):**

```mermaid
sequenceDiagram
    participant T as PG backend (txn)
    participant W as WAL
    participant D as delta store
    participant R as reader (same instance)
    participant P as publisher bgworker
    participant I as Iceberg catalog
    T->>W: DML rows (rmgr record, in-txn)
    T->>D: delta append (in-txn staging)
    T->>W: COMMIT (delta record durable BEFORE ack)
    W-->>T: ack (cloud never in the loop)
    R->>D: scan = published snapshot + delta + own txn
    P->>D: coalesce segments -> parquet PUTs
    P->>I: commitTable (retry + liveness)
    I-->>P: new snapshot id
    P->>D: ledger write (segment -> snapshot) -> segment deletable
    Note over I: other engines (Trino/Spark)<br/>see rows ONLY here
```

## 2a. Seam conformance: build on Postgres, or justify the delta (2026-11-20)

*(Review question: is every capability here built on a battle-tested
Postgres subsystem, or are we inventing a parallel one? All facilities
cited below were verified present in this tree.)*

| Capability | Postgres subsystem we ride on | Verdict |
|---|---|---|
| delta durability | **plain catalog tables**: a committed transaction's INSERT of its delta segment is WAL-fsynced at COMMIT by the machinery that has logged every row since 1987; crash recovery, physical replication, basebackup, checksums — all inherited, zero new code | ✅ PG-native (see D1-rev) |
| crash visibility of staged rows | PG recovery restores the delta table like any table | ✅ |
| publish idempotency ledger (§4.4) | the delta row itself carries `published` + `published_snapshot_id` columns — a ledger file is unnecessary; UPDATE visibility via MVCC | ✅ PG-native |
| publisher / compactor processes | **dynamic background workers** (`postmaster/bgworker.h`, `WaitLatch` sleep/wake) — the autovacuum model: launcher + workers, `cost_limit`-style I/O throttling borrowed from `autovacuum_vac_cost_delay` | ✅ PG-native |
| shared coordination (work queue, leases) | shared hash + `dsa`/`shm_toc` primitives bgworkers already use | ✅ PG-native |
| temp/spill files | `BufFileCreateFileSet` / `FileSet` (`storage/buffile.h`) — never hand-rolled file management | ✅ PG-native |
| read caching (in-process) | per-backend LRU in the Rust core (P0, landed) | ⚠ justified delta — see C1 |
| read caching (shared disk, v2) | `SharedFileSet` + `dsa` for cross-backend coordination | ✅ PG-native (v2 plan) |
| WAL alternative channels | logical decoding messages (`replication/logical.h`): evaluated, **rejected** for delta durability — see D1-rev rationale | recorded |

**D1-rev (supersedes D1, 2026-11-20 — per RULES §7): the delta store is a
Postgres TABLE, not custom WAL records and not segment files.**

- Original D1: custom rmgr (`RegisterCustomRmgr`, verified at
  `rmgr.c:107`) logging delta records, replayed at startup into a
  hand-managed segment store under `pg_lakehouse/delta/`.
- What broke in review: EVERYTHING the rmgr bought is what a plain
  INSERT inside the committing transaction already provides —
  WAL-fsync-at-commit ordering, crash replay (the row IS the durable
  record; recovery restores it), physical-standby inheritance. The
  custom route then adds three hand-rolled subsystems PG already owns:
  replay (redo callbacks), segment fsync/enumeration, and a ledger
  file — each a correctness surface the delta-as-table design deletes.
- The rmgr route is RETAINED as a recorded alternative for one
  scenario only: if measured delta-INSERT overhead (buffer-manager +
  TOAST traffic) materially regresses bulk staged loads, a rmgr writing
  pre-serialized batch payloads (one record per flush, not per row)
  becomes the escalation — with the crash tests of §7.2 P3 as the
  identical acceptance bar either way.
- Logical decoding was evaluated as the other "PG WAL" channel and
  rejected: its delivery semantics are consumer-driven (slot retention,
  lost on slot drop), it requires `wal_level=logical` WAL amplification,
  and — decisively — it does not participate in crash RECOVERY (the
  delta would be decodable-but-not-replayed exactly when G2 needs it).

**C1 (justified delta — the read cache is not a parallel buffer pool).**
Postgres's buffer manager is a page-cache for relations going through
smgr; lakehouse bytes come from object stores over HTTP(S) via
`object_store`, in file formats with no page structure. Routing them
through shared_buffers would mean fake relations + smgr games — a
fragile inversion of the seam. The cache therefore lives in the layer
that performs the I/O: per-backend LRU in the Rust core (landed, P0),
promoted to a shared disk cache on `SharedFileSet` + `dsa` (both
verified in-tree) only when measurement shows multi-backend locality
matters. The OS page cache already covers local-FS (`file://`) reads —
our cache earns its keep specifically on network object-store reads.

## 3. A — the staged-delta layer

### 3.1 Representation

Per managed table, an in-instance **delta** logically partitioned by
commit: `{inserted rows, tombstoned (file, row-pos) pairs}`. Content is
exactly what slice 28 already accumulates in memory (LakehouseWriteEntry
staged_values + tomb_files) — this slice generalizes it from
transaction-lifetime to committed-but-unpublished lifetime, and makes it
durable.

Row encoding reuses the writer's row-JSON (write path, doc 06 §4) — the
publisher must re-encode only once, at file emission; the delta stays
typed-binary (the staged accumulator's existing representation) so
re-reads never re-parse text.

### 3.2 Durability: a custom WAL resource manager (the load-bearing decision)

**Decision D1** *(SUPERSEDED by D1-rev, §2a — the delta store is a
Postgres table; the rmgr route below is the recorded alternative kept
for the measured-escalation scenario only)*. Delta records go through **Postgres WAL via a custom
resource manager (RM_LAKEHOUSE_ID)**, not a bespoke sidecar log.

- A commit that staged N rows / T tombstones emits one delta WAL record
  (rmgr ID from the core-allowlist rmgr table — the only core-adjacent
  edit; feasibility pre-checked: `RmgrIds` reserve a slot for extensions
  via RM_MAX_ID, custom rmgrs are a supported custom-WAL facility in
  the resource-manager lineup of this tree).
- PG's existing commit machinery then provides, for free, exactly what
  a hand-rolled WAL would have to re-earn: **fsync-at-commit ordering**
  (the delta is durable before COMMIT acks), **crash recovery** (startup
  replay reconstructs every unpublished delta — G2), **physical
  replication** (standbys replay deltas, so a promoted standby inherits
  the delta; publishing it afterwards follows the hold in
  [06i](modules/06i-lake-compute-topology.md), "Recovery that can lose an
  S2 tail", and 04a's cutover rule), and **PITR** (restore point includes
  staged state).
- Records larger than `XLogRecordMaxSize` chunk (records are chunked by
  XLogInsert machinery; the redo function reassembles — same contract
  bulk WAL records already follow).
- **Redo semantics:** replay appends the delta to the on-disk delta
  store (§3.3). Undo does not exist (deltas are never rolled back; the
  transaction's own abort never wrote one — abort still prunes in-memory
  staged state exactly as today).

**Rejected alternative (recorded):** sidecar fsync'd log per table in
PGDATA. Rejected because it re-implements replay, replication shipping,
and fsync ordering that PG gives free; risks divergence between the
sidecar and WAL during crash-recovery edge cases; and adds a second
durability surface to secure (RULES §6: the sidecar would carry row
data, not credentials — but it still must not escape backup tooling).

**Explicit consequence (visibility, G5):** after COMMIT, other engines
(Trino, Spark) do NOT see the rows until the publisher commits an
Iceberg snapshot. PG sees them immediately (delta read-through, §3.4).
This is a real semantic change vs doc 07 §2's "commit includes remote
commit" and is gated on it: §7.3/R2 requires it be opt-in per table
(`lakehouse.write_mode = 'staged'`, default remains 'cow') until the
whole doc is implemented and lived with.

### 3.3 Delta store (D1-rev: a Postgres table)

One catalog table, `lakehouse_delta_segments`, stores committed-but-
unpublished segments: one row per flush (relid, typed-batch payload as
bytea — the same accumulator representation, never re-encoded —
`staged_at`, `published`, `published_snapshot_id`). Durability,
recovery, replication, and basebackup are inherited from the heap/WAL
machinery; the "ledger" of §4.3 is the row's own columns. Retention: a
row is deletable only after `published` is set, and the publisher deletes it
in the transaction that published it (§4.3); autovacuum reclaims the space. Large payloads ride TOAST —
battle-tested chunking we do not re-implement.

### 3.4 Read-your-writes through the delta

The existing own-writes overlay (tableam scan: staged rows served in
loop after drain, tombstone filter per file) generalizes: the scan
merges (a) the current published snapshot, (b) unpublished delta
segments, (c) the transaction's own uncommitted staging — in that
order, tombstones applying from all three. Because tombstones are
(file, absolute-row) against a pinned snapshot (the doc-14 V2 lesson:
identity must be snapshot-scoped), the scan pins its snapshot exactly as
today; delta merges are append-only and cannot disturb file identity.

**Columns and conditions (2026-12-25).** The plan narrows (a) as it does for a
direct-write table: only the columns named are read, and files and row groups
that the predicate excludes are skipped. Rows of (b) are decoded for those
columns, and rows of (b) and (c) meet the conditions in the executor. Parallel
workers share out the files of (a) and the segments of (b); a transaction with
rows of (c) in the table reads it serially, as only its own process has them
([spec 22](22-managed-vs-fdw-shapes.md), `managed-staged-scan-check.py`).

**Implementation (2026-12-04, #149).** A staged scan — a table-level
`WITH (write_mode='staged')`, since extension 0.13 the table's row (§3.7), or
the session GUC — installs its view at the first
row, and a parallel read when it sizes its shared state: `install_staged_read` reads, under the scan's REGISTERED snapshot (the
managed cut's precedent — in READ COMMITTED a fresh snapshot taken at the first
row would break cursor semantics and per-statement cross-table consistency),
the relation's published base — `managed_tables.base_snapshot_id` since
2026-12-10 (extension 1.38: an explicit pointer the publisher sets to the
newest, by ancestry, of the snapshots the publish committed or found already
landed and of the current base, and returns; no rule over the published
segments orders them by publish time, since segment ids are minted at
staging and need not commit in order and snapshot ids are minted from the
clock here and at random elsewhere). A relation without a pointer falls
back to the pre-1.38 rule, `max(published_snapshot_id)` over
`lakehouse_delta_segments WHERE published AND authority_id IS NULL` (legacy
publishes only, the publisher's own filter), and
the unpublished delta payloads, then opens the read session pinned to that
snapshot (served first, then the own-writes overlay, then the delta). The base is
the LEDGER's newest published snapshot, not the catalog's current one:
`publish_staged_core` commits the catalog snapshot and flips the ledger rows in
one transaction, so a reader whose PostgreSQL snapshot predates the flip but
whose catalog contact sees the new snapshot would read those rows twice, and the
reverse interleaving would hide them from both halves; one snapshot deciding both
makes the view exactly consistent for append-only publishes. Until anything is
published there is no catalog contact at all (delta-only, as the R2 bypass had
it); an explicit `snapshot_id` pin is honored as-is and the delta is skipped for
that scan. Until this landed a staged scan was delta-only, so a table read as
EMPTY from the moment its segments were published (ds3 pilot,
`usage_events_mirror`: 0 rows with the parquet in the catalog). Known limit: the
ledger records only segment publishes, so a direct-mode COW rewrite on the same
relation advances the catalog past the ledger's newest id and a staged reader
stays on the ledger base until the next publish. *(Superseded 2026-12-26: this
sentence went on to call mixed COW + staged writes on one relation "not a
supported shape". Nothing refused them, and D2 below asks for them: §3.6 has
the rules, by which such a commit moves the base itself.)* Re-pointing a table's identity with
`attach_table` after a publish makes every staged read fail loudly (the pinned
snapshot is absent from the new remote table) instead of the old silent 0 rows.
`ANALYZE` installs the same view before counting, so `reltuples` is base + delta.
Pinned by `fixtures/staged-read-check.sh` against the live stack.

FDW external tables are unaffected (they never write).

### 3.5 What may be staged (scoping decision D2 — the rigor cross-check)

Deferred publish is **safety-critical for rewrites**. Append-only
publishes are trivially commutative (new manifest entries can be added
on top of ANY base; conflict retry just re-plans). COW rewrites are
NOT: a tombstone is position-based against a base file that a competing
publisher may have replaced (slice 28's lost-update liveness check
would fire *after* the transaction already acked — an unacceptable
error surface).

Therefore:

| DML | Staged (deferred publish) | Reason |
|---|---|---|
| INSERT | **yes** | appends commute; publish conflict = retry with fresh base |
| DELETE/UPDATE (COW) | **no — synchronous COW commit (doc 07 §2)**; on a staged table by the rules of §3.6 | position-tombstones demand base-file liveness at commit time; deferring moves lost-update discovery past the ack |
| DELETE/UPDATE via DV (doc 14 V3, merge-on-read) | **yes** (second phase) | DV blobs are also file-scoped but their publish is ADDITIVE (delete-file manifest entry), same commutativity as appends; the V3 machinery lands first |
| MERGE | decomposes per doc 07 §3 → follows the two rows above | |

**Superseded decision on deferred mutation.** [Doc 18](18-anvai-lake-dml.md#5-read-rules-mvcc-and-conflict-handling)
requires stable row-version identity, durable operation membership and
writer coordination before enabling staged UPDATE or DELETE. Emitting
a DV adds a delete representation while still targeting a physical file
version. A competing rewrite or delete can invalidate that target.
Append retries also require compatible table identity, schema/spec and
durable reconciliation of unknown outcomes. These conditions supersede
the commutativity assumptions above and apply to the R4 rollout gate.

Consequence: staged mode's biggest win (INSERT throughput, P1/P2/P4 for
bulk loads) lands first with the least semantic risk; UPDATE/DELETE
coalescing arrives with V3 DVs, where the publisher can merge MANY
transactions' tombstones into ONE rewrite (P3 amortization: the batched
COW rewrite that today runs per transaction).

### 3.6 UPDATE, DELETE and MERGE on a staged table (2026-12-26)

**Status: published rows are in the code (step 1); own rows are a design (step
3); unpublished rows are refused, by decision.**

**The defect this replaced (from the first staged commit path on).** On a
staged table with published rows, at the commit of the transaction:

- an `INSERT` and a `DELETE` in one transaction reported the delete and kept
  the row: an entry with new rows went to the ledger and its tombstones were
  not read;
- a `DELETE` alone committed an overwrite in the lake, and the table kept
  returning the row, because nothing moved the base the read pins; a later
  `UPDATE` or `DELETE` could then fail with `40001`;
- an `UPDATE` kept the old row and added the new one, and the next publish
  put the duplicate in the lake.

A copy-on-write table was right in all three. On a table that has no
`write_mode` option, an `INSERT` from a session whose `write_mode` is `cow`
committed to the lake and moved no pointer; sessions that read the table in
staged mode did not see those rows until a publish that had something pending.

**The invariant.** A staged read returns the base plus the unpublished
segments. That is right only while no unpublished segment is already in that
base. A publish keeps it so: it reconciles every pending segment against the
head before it moves the base. A commit of the table's own moves the base only
to a direct child of it, in which nothing of another writer can be.

**One rule per kind of row.**

| The row is in | Rule | Status |
|---|---|---|
| the published base | Tombstone; one overwrite snapshot at commit; the base moves to it in the same local transaction | in the code |
| a committed, unpublished ledger segment | Refused with `55000` and a hint: see below | in the code |
| this transaction's own staged rows | Removed or replaced in the transaction's memory, by command | design (step 3); refused with `55000` today |

**Published rows (step 1).**

- *Which tables.* A table that has a published base: its pointer, or without
  one its newest published segment. The state decides, not the mode of the
  session that writes. The scan still follows the mode: a `DELETE` in a session
  that reads such a table in `cow` mode does not see its pending rows.
- *The base moves over its direct child only.* The commit takes an id for its
  snapshot while the head of `main` is the base, moves the base to that id, and
  then succeeds only as a child of the old base; it does not plan again over
  another head, whatever `lakehouse.commit_retries` says. If the lake is ahead of the base already, an append commits as
  on a table without a base and leaves the base where it is, and a change of
  rows read from the base is refused.
- *The whole entry commits together.* A transaction that tombstones a
  published row sends its new rows in the same overwrite snapshot: the
  replacements of an `UPDATE` and its plain `INSERT`s. Another engine never
  sees a delete without its replacement. Those `INSERT`s do not wait for
  `publish_max_delay`. A staged transaction with no tombstone stays deferred.
- *Locks first.* Before any encoding or upload at commit, in relation-OID
  order: the publisher's advisory lock, then the table's row of
  `lakehouse.managed_tables` `FOR UPDATE`. The writer waits for them; a
  rewrite, which takes the same pair, does not. An append to a table without a
  base takes the advisory lock shared, so that no first publish and no
  `adopt_base` comes between, and appends do not wait for each other. The
  locks are held to the end of the transaction, uploads included; a publisher
  that comes to the table waits, and its other tables with it.
- *Order at commit.* Locks and checks of the base; the staged captures of the
  transaction's other tables; the files of every table written and uploaded;
  the checks of every `TRUNCATE`; each base moved; PostgreSQL's check of a
  serializable transaction; then the remote commits, a `TRUNCATE`'s last. A
  failure or a cancel before the first of them leaves every managed table as
  it was. From there to the end of the transaction a cancel waits, because
  PostgreSQL and other callbacks still work after the remote commits and would
  take it. Foreign tables of the transaction commit in a callback of their own,
  before all this.
- *The move is checked.* It names the old base and fails if nothing matched. A
  table that the transaction itself drops has no base to check or to move.
- *Errors.* `40001` where a retry helps, `55000` where it does not. While a
  statement runs and the head is not what the scan read: `55000` only if no
  transaction holds the publisher's lock, the base, read afresh, has not moved,
  and it is not the lake's head; the lake is ahead then. Otherwise `40001`. At commit, under the locks, no publishing
  transaction of this database is open, and the named parent stops one whose
  reply was lost: the base has moved since the statement read it, `40001`; it
  has not and the lake is ahead, `55000`. The catalog's refusal of the commit
  is `40001`. A later read of a staged table in a transaction with tombstones
  raises `40001` if the base has moved. The hint of the `55000` names
  `lakehouse.publish_staged` for a table with pending rows and
  `lakehouse.adopt_base` for one without; the latter has refusals of its own
  (not the owner, a session in `cow` mode, a time-travel pin). A table pinned
  to a snapshot that is not the head refuses changes with `55000` and says how
  to clear the pin.
- *Not in one transaction.* `publish_staged` and `adopt_base` refuse a table
  whose published rows the transaction has changed (`55000`).
- *Readers.* The base is read under the scan's snapshot: an older snapshot
  keeps reading the old base and a newer one reads the new. Pending segments
  are appends and stay valid over the new base.
- *What can leave the lake ahead.* The server stops after a remote commit; the
  session is ended after one (`pg_terminate_backend`, `transaction_timeout`);
  the reply to one is lost; the commit of a second table is refused after the
  first has landed. The client loses its connection, or gets `40003` for a
  conflict or an unknown outcome and the error's own code otherwise. If tables
  are known to have landed, the context names them. Reads show the old rows
  until the base is repaired as the hint says. `TRUNCATE` has the same window.

**Unpublished rows: refused, by decision of 2026-12-26.** An `UPDATE`, `DELETE`
or `MERGE` that reaches a committed row that is not published yet fails with
`55000`; the hint is to run `lakehouse.publish_staged` on the table and retry.
Two other rules were weighed, and are possible later work:

- *Publish first, then change, in the same statement.* The statement's snapshot
  is older than its own publish, every such change makes small files against
  the publish policy, and the wait for the publisher is one that the deadlock
  detector does not see.
- *Replace the pending segment locally.* As first designed it is unsound. A
  publish whose reply was lost ends locally, and the catalog can still apply it
  later: a segment replaced in between leaves its deleted rows in the lake and
  has the survivors published a second time. A publisher that skips a segment a
  writer has locked moves the base without having reconciled it, against the
  invariant. And a transaction that changes a published row and a pending one
  can land its overwrite and lose the local replacement. A sound form needs
  every publish that was ever sent to be durably marked, and the replacing
  segment to carry the ids it replaces.

**Own rows (step 3).** A row the transaction itself staged is removed or
replaced in memory. A removal is recorded with its subtransaction and
command, as an insertion is, and the row is kept until commit: a savepoint
rollback restores it and an open cursor still sees it. This section covers
staged tables; on a copy-on-write table own rows stay refused.

**What stays refused.** `ON CONFLICT`, the target's `ctid`, row triggers and
enforced foreign keys, `PREPARE TRANSACTION` with pending writes, and a base
that carries Iceberg delete files. Bound-capture tables keep their own rules
([doc 18](18-anvai-lake-dml.md)).

**Deferred mutation is not this.** Tombstones kept in the ledger and
published as deletion vectors (the "second phase" row of §3.5) need stable
row identity, a mask on every read path and publisher merging. That is train
R4 of [the roadmap](12-roadmap.md), whose code waits for the R2 gate. The
roadmap's line that the direct copy-on-write profile "stays as it is" is
amended by the step that widens it, not here.

**Tests.** `staged-mutation-check.py` has those of step 1; the list below is
also what step 3 owes. Each case is compared with a heap copy three ways: in
the managed table, in the lake, read from its manifests and data files with
avro and Arrow, and again after a publish.
Cases: each statement alone and in every mixed order, `MERGE` with each
action, published and own rows and a predicate that also hits pending ones,
savepoints, a publisher at each point of the statement, a publish that
landed and lost its local commit, two writers, `READ COMMITTED`, `REPEATABLE
READ` and `SERIALIZABLE`, a refused or lost lake commit, a staged and a
copy-on-write table in one transaction, `TRUNCATE` before and after,
parallel reads, `count(*)` and `ANALYZE` afterwards.

### 3.7 Where a table's write mode comes from (2026-12-27)

A table's mode is the first of three that is set:

1. its option, `WITH (write_mode = ...)` or `ALTER TABLE ... SET`;
2. its row of `lakehouse.managed_tables` (extension 0.13), written by
   `SELECT lakehouse.set_table_option('t', 'write_mode', 'staged')`; a NULL
   value resets it;
3. the session's `lakehouse.write_mode`.

The row needs no core patch, as the table's other settings in it
([module 04c](modules/04c-publication-scheduler.md#where-a-tables-values-come-from)).
The option and the row belong to the table and hold for every session; the
setting is each session's own.

- *When it is read.* Every reader and writer asks when it runs
  (`lakehouse_rel_write_mode`), and reads the row only where the table has no
  option. A scan asks once, when it begins, and the leader's scan goes on to
  the rows not yet published by that answer alone. A parallel worker does
  not decide: it reads the plan and the segments that the leader hands it,
  and goes on to the rows not yet published where it was handed segments.
  The mode a worker resolves for itself is the leader's, since the leader
  holds the table open and gives the worker its settings; nothing in a
  worker depends on it. A statement prepared earlier follows the row the
  next time it runs. Until this change the leader's step to those rows, and
  the row count that `ANALYZE` takes, asked the session's setting and the
  option again.
- *A reader with an older snapshot.* The mode is read as of now, the table's
  rows as of the reader's snapshot. A statement whose snapshot is older than
  the change, and which first reads the table after it, therefore reads in
  the new mode what its old snapshot shows: a `REPEATABLE READ` or
  `SERIALIZABLE` transaction that began before the change, and in `READ
  COMMITTED` a statement that was already running, such as a query in a
  `STABLE` function that the statement calls late, or a cursor declared
  before that reaches the table through such a function. (A cursor on the
  table itself holds a lock that the change waits for.) For a table made
  staged, that is the base and the waiting rows as
  they were then: a table whose base was recorded after the snapshot shows
  such a reader none of the lake's rows, until the reader's transaction
  ends. `ALTER TABLE ... SET (write_mode)` does the same, and so did a
  change of the option before 0.13. A `READ COMMITTED` statement that
  starts after the change is not affected. No test; by hand (2026-12-27), on
  a table without a base a `REPEATABLE READ` reader in a `cow` session with
  a snapshot from before the change read the one row its snapshot showed, in
  the staged mode, and the second review round saw a running `READ
  COMMITTED` statement count none of 100 rows through a `STABLE` function.
- *Plans.* No result depends on the mode a plan was made under. Estimates
  do: a staged table takes no statistics from its snapshot
  (`lakehouse_managed_stats_options`), so the function invalidates the
  table's plans, and a kept plan is made again with the estimates of the new
  mode.
- *A transaction that writes.* A transaction's write state for a table
  takes the table's mode at its first change and keeps it to its end: the
  rows are committed in that mode. Until the first change the state follows
  the table, so a table that is created remotely
  (`lakehouse.create_remote`), given its mode and filled in one transaction
  is written in the mode it was given, and so is one whose first insert was
  undone by `ROLLBACK TO SAVEPOINT`. Once the transaction has changed the
  table, the function refuses a value or a reset that would give the table
  another mode than the one the changes were made in (`0A000`, with the hint
  to commit first). Before this the state kept the mode of the moment it was
  made, and rows written after a change went where the table's scans did not
  read. A `SET` or `RESET` of the option that would give the table another
  mode than the changes were made in is refused in the same way
  (`managed-staged-scan-check.py`). *(Superseded 2026-12-27: until the
  statement took `ACCESS EXCLUSIVE`, below, only a reset that fell to
  `staged` in the row was refused.)* A change of the session's setting in
  such a transaction is not refused; by reading, the rows already written
  are then read in the new mode and committed in the old.
- *A change while rows wait.* Rows that wait in the ledger are read only in
  the staged mode. While a table has any, of committed transactions or of
  the caller's own, its row may be set to `staged` and to nothing else: `cow`
  and a reset are refused (`0A000`, with the hint to publish first), as
  `ALTER TABLE ... SET (write_mode = 'cow')` is
  ([module 03](modules/03-managed-visibility.md)). The value the row has is
  no change and passes. Rows that the caller's transaction wrote in the
  `cow` mode do not wait: naming `cow` for the row is then allowed. Until
  the review of this change it was refused, with the words for waiting rows.
  `ALTER TABLE ... RESET (write_mode)` is refused while rows wait, unless
  the row says `staged`: the rows are then still read. Under the option
  `staged` the mode stays; under the option `cow` that reset makes the table
  staged, like the function on a table without the option, with the same
  need for a base (below). A table that has the option is
  held to the same rule, although the option decides its mode. So a row that
  said `cow` before the table got the option and its rows cannot be reset
  either while rows wait: set it to `staged`, or publish.
- *A change of the option between its check and its change.* Core calls an
  object access hook when `ALTER TABLE` has changed a relation's `pg_class`
  row, before anyone sees the change. For a managed table the hook compares
  the options that core stored with those before. Where `write_mode` or an
  option that names the remote table (`table`, `endpoint`, `warehouse`,
  `s3_endpoint`) differs, it takes `ACCESS EXCLUSIVE`, the lock of the
  function, keeps it to the end of the transaction, and then checks; a
  refusal undoes the statement. So a writer that has staged rows has
  committed them or gone when the check looks, and until the options are
  committed no writer stages rows, no scan of another session is open, and
  the function and every other `SET` or `RESET` wait. Which table the name
  means, whether the caller owns it, how a value is spelled and whether the
  transaction may write at all is core's, settled before the hook. The
  utility hook takes the same lock ahead of the statement, so that core does
  not first take `SHARE UPDATE EXCLUSIVE`, write the `pg_class` row and then
  wait with both: a `TRUNCATE` or a `GRANT` of the transaction it waits for
  would deadlock with it (`40P01`). That remains where the utility hook did not
  run or the name came to mean another table after its last look. As with any
  `ALTER TABLE` that takes this lock, a transaction that has itself used the
  table deadlocks with another one that has used it and then asks for a lock
  that conflicts with that use, such as a `TRUNCATE` or its own change.
  Core's own work on a managed table loads the library, so a session's
  first statement is checked as well. *(Superseded 2026-12-27: the check ran
  in the utility hook ahead of the statement, under `SHARE UPDATE
  EXCLUSIVE`, which admits a writer, and before that under no lock that
  lasted. A row staged between the check and the change, a table renamed
  into place, a value without quotes or a session that had not loaded the
  library could leave committed rows that no scan read.)*
  `managed-staged-scan-check.py` has the writer on both sides of the change,
  two identical statements, the deadlock of two readers, a reader's `GRANT`
  and its own change while another session's change waits for it, a managed table that
  takes the place of a managed one, of a heap table and of none, a row that
  an event trigger of the statement stages, a parent with a child, a table
  that gets its identity meanwhile, a materialized view, a
  server without preload, and the statements that core refuses without a
  wait: another kind of statement or relation, a caller who is not the owner,
  a read-only transaction.
- *The row under the option `staged`.* While the table's option says
  `staged`, the row does not leave `staged`, with rows waiting or without:
  `cow` and a reset of the row are refused (`0A000`). With `staged` in the
  row a reset of the option needs no check, since the table stays staged;
  with another value there it relies on the check that no rows wait. The way to another
  value is to reset the option first, which leaves the table staged by its
  row, and then to set the row: that call holds `ACCESS EXCLUSIVE`, no
  writer is at work, and the check for waiting rows sees all of them. Under
  the option `cow` no rows are staged, and the rule for waiting rows is
  enough.
- *The lock.* The function locks the table `ACCESS EXCLUSIVE` to the end of
  its transaction, before it locks the row. No other session has a scan open
  while the mode changes, and a transaction that has staged rows has
  committed them or gone, so the check sees them
  (`managed-staged-scan-check.py`). The lock does not wait for the caller's
  own scans: with a cursor of its own open on the table, or from inside a
  query that reads the table, the call is refused (`55006`), as `ALTER TABLE`
  refuses it. `ALTER TABLE ... SET (write_mode)` takes the same lock
  (above). *(Superseded 2026-12-27: it took `SHARE UPDATE EXCLUSIVE`, and a
  row staged between its check and its change was not seen by the check.)*
  The function checks that the caller owns the table before it
  waits for the lock and again once it holds it.
- *Lock order.* Every setting of `lakehouse.set_table_option` locks the
  table before the row. The other settings take `ACCESS SHARE` on the table,
  the lock that the row's trigger (`guard_capture_legacy_attach`) takes when
  the row is updated; until 0.13 they locked the row first, and such a call
  and a change of the mode could wait for each other. By reading, a writer
  at its commit, a publish, `lakehouse.adopt_base` and a rewrite hold a lock
  on the table when they touch the row, and `lakehouse.attach_table` takes
  it in the trigger of its `INSERT`, ahead of the row. The lock is taken by
  `LOCK TABLE` as the caller, so an owner who has revoked every privilege on
  the table from itself is refused there (`42501`) for the other settings;
  until 0.13 the trigger took it as the extension's owner. A change of the
  mode takes its lock in C and asks for ownership only. Tested for the order
  (`managed-staged-scan-check.py`: the other setting waits for the table);
  the mutual wait itself was not reproduced.
- *A table made staged that already has rows in the lake.* A staged table
  reads the lake through its recorded base. A table that was written in
  `cow` mode has none, so once it is staged its scans return none of the
  lake's rows until a base is recorded: by `SELECT lakehouse.adopt_base('t')`
  or by the next publish. The option behaves the same. So does `ALTER TABLE ...
  RESET (write_mode)` on a table whose option says `cow` and whose row says
  `staged`: that reset makes the table staged. Do both in one
  transaction, so that no other session reads the table between the two; the
  lock is held to its end: `BEGIN`, then
  `SELECT lakehouse.set_table_option('t', 'write_mode', 'staged')`, then
  `SELECT lakehouse.adopt_base('t')`, then `COMMIT`
  (`managed-staged-scan-check.py`). The function gives no notice. What it
  can see without a request to the catalog is that the row has no base, and
  that is true of every new table
  as well: of one that will never have rows in the lake before its first
  publish, where the notice would be wrong, and of one that names a remote
  table full of rows, where it would be right. Only the catalog tells the
  two apart.
- *A table under capture* is written staged whatever is set, and its scans
  refuse another mode. A value for its row is refused (`0A000`), and the row
  of an enrolled table cannot change at all. A value that the row got before
  the table was enrolled is therefore not read by its scans, which go by the
  option and the session's setting as before 0.13
  (`lakehouse_bound_scan_write_mode`): a `cow` there could not be taken out
  again and would refuse every scan. Its writes and the test for a join
  filter do not read the row either. By reading; no test enrolls a table
  with a value in its row.
- *A text that is neither mode*, which only a write past the function
  leaves, fails each read and write of the table (`22023`) until it is set
  again.
- *Carried by a dump.* Since extension 0.15 the value travels in the table's
  by-name record, in a dump with data, with the row's other settings, and the
  re-attachment after a restore sets it again
  ([module 03](modules/03-managed-visibility.md#logical-dump-and-restore-2026-12-09-probed)).
  *(Superseded 2026-12-27: it was not carried; a table staged by its row alone
  wrote to the lake after a restore.)*
- *An older library* does not read the row and says nothing. A table that
  is staged by its row alone then reads and writes in each session's mode,
  `cow` by default, and a session in `cow` mode does not read its rows that
  wait. Before going back, publish such a table, or give it the
  option (`ALTER TABLE ... SET (write_mode = 'staged')`).

Tests: the `table_settings` regression test, without a catalog, and
`managed-staged-scan-check.py` on a table with a published base; the latter
has the transaction cases, on a write state left by a publish of nothing,
a `TRUNCATE`, a change undone by `ROLLBACK TO SAVEPOINT`, the kept plan, the
change and `lakehouse.adopt_base` in one transaction, and the two cases with
a second session held at a known point: the reset of the option, and the
order of the locks. No test runs `lakehouse.create_remote` before the change:
the fixture's catalog creates no table. Not tested: a change in a
transaction that is then prepared (`PREPARE TRANSACTION`), and a library
older than 0.13 beside the 0.13 extension.

## 4. B — the publisher thread

### 4.1 Shape

One **dynamic background worker** (per instance; leases tables via a
shared-memory work queue, 13-review #7's lesson: per-table, never a
process global). Wake triggers: (a) delta bytes/rows above threshold,
(b) age of oldest unpublished segment above a deadline, (c) idle
(quiesce: publish anything left, then park). *(Superseded 2026-12-22: a
note of 2026-12-17 here said that none of the three triggers was
implemented and that the worker slept `lakehouse.publish_max_lag` between
cycles. The byte and age triggers now exist, as the next paragraph says;
there is still no row threshold and no idle quiesce.)*

**The loop as it runs (2026-12-22).** Each cycle takes the tables that are
due under the [scheduler's two rules](modules/04c-publication-scheduler.md#the-rule)
(the age of the oldest unpublished segment, or pending payload bytes),
oldest unpublished segment first, and publishes them one at a time, each in
its own transaction. It leaves the others to coalesce. The next cycle
starts at the earliest age deadline among them, and no later after this one
started than `lakehouse.publish_max_lag` or the shortest
[delay in use](modules/04c-publication-scheduler.md#where-a-tables-values-come-from). A
publish that fails is logged with the SQLSTATE and message it raised, and
is retried after a
[backoff per table](modules/04c-publication-scheduler.md#failure-and-backoff)
that doubles from two seconds to five minutes (extension 0.6; a database
whose extension is older retries at every cycle). The worker reloads its configuration on
SIGHUP, so a changed `lakehouse.publish_max_lag` wakes a sleeping worker
and applies from then on. After a cycle it waits at least one
second: a lag of zero means that floor, not a loop without a pause. A lag
above the shortest delay in use has no effect. A reload or a shutdown ends the wait
early, and after a reload the next cycle starts at once. The lag is at most
2147483 s, so that the wait fits the latch timeout in milliseconds. Pinned by
`fixtures/publisher-reload-check.sh` and `fixtures/publisher-deadline-check.sh`
against the live stack.

**Scope (per-table opt-in, extension 1.30):** the worker drains only the
tables that opted in with `WITH (auto_publish = on)`; nothing is handed to
it by default. Since extension 0.11 a table without that option can opt in
through its row of `lakehouse.managed_tables` instead
(`lakehouse.set_table_option`,
[module 04c](modules/04c-publication-scheduler.md#where-a-tables-values-come-from));
the option wins where both are set, and "the option" below means either. The discovery query still sees every relid with unpublished
legacy segments, but the cycle keeps only those for which
`lakehouse.table_auto_publish(relid)` — the same predicate — is true. A
relid with no relation in the worker's database (a delta ledger restored
from a dump of another database) or without the option is skipped, not
published. Rationale: the ds3 pilot's first `start_publisher()` flushed
dump-restored fixture tables (27-column, 456k rows) because every relid with
unpublished segments qualified. The opt-in gates the WORKER only: manual
`lakehouse.publish_staged(relid)` / `lakehouse.publish_table(relid)` are
explicit intent and never consult it. Pinned by `regress/lakehouse/publisher`
(the predicate) and `fixtures/publisher-scope-check.sh` (the worker's
commits, against the live stack).

Discovery joins delay candidates and grouped unpublished legacy rows in
one statement. Each OID receives one policy resolution, including opted-in
tables with no pending rows that still bound the sleep. Due tables stay in
oldest-first order with OID as the tie breaker. Only their OIDs survive
the discovery transaction. The worker checks opt-in again at the start of
each publish transaction, since another table can have held up the cycle.
The isolated [worker fixture](../../src/test/lakehouse/fixtures/publisher-discovery-check.py)
covers opt-out during such a wait and explicit manual publication.

Two adjacent questions are deliberately OUT of this scope and remain as they
were: (a) an opted-in table that has no `lakehouse.managed_tables` identity
row passes the predicate (relam + option only; such a table has no row to
opt in through) and then fails per table
inside `publish_staged_core` with the existing "no lakehouse identity" error
— logged at every attempt, never published, and it cannot affect other
tables; the operator opted it in, so the log line and the failure on
`lakehouse.publication_status` are the right feedback. From extension 0.6 the
attempts back off like any failing table's
([module 04c](modules/04c-publication-scheduler.md#failure-and-backoff)). (b)
No age watermark refuses old restored segments: an opted-in table's segments
are due at once by their age and are drained at the worker's next cycle
(the age rule takes old segments; it refuses none). The predicate also fails soft for a table whose
`pg_class.reloptions` cannot be loaded at all (the relation open sits inside
its own `PG_TRY`): such a table is skipped with a log line and the cycle
continues for every other table, preserving the worker's "one bad table never
wedges the loop" invariant.

### 4.2 Emission (small-file prevention, G3)

**2026-12-13.** At 688c9447a09 the legacy publisher grouped commits but
flushed each nonempty segment. Plain push guessed 64 bytes per row at open,
streamed push counted JSON and both buffered complete uncompressed files.
[05d](modules/05d-parquet-emission.md) defines one output-byte policy and
ownership boundaries. A marker owns a set of files. A cycle can publish
several markers. No new retry or durability guarantee follows from packing.

### 4.3 The published-snapshot ledger (in-row: `published`, `published_snapshot_id`)

**2026-11-21 qualification update.** The [publication contract](16-release-reassessment-and-scale.md#publishing-must-reconcile-remote-success-with-local-visibility)
supersedes the proposed recovery mechanism below. Use a durable claim for
the exact segment IDs before network I/O, a stable operation marker on the
remote commit, and a local completion record after remote verification.
Use bounded multi-segment batches independently of Parquet file boundaries.
A lease must survive the local transaction that records the claim, and a
resumed publisher must recover or reconcile the existing operation before
opening a new claim. Distinguish a rejected commit from an unknown result.
A completed ledger entry is eligible for cleanup only when its recovery
state and every supported reader's pinned snapshot allow retirement.

**A publish deletes the rows it published** *(2026-12-25)*. The rows of a
legacy segment are in the remote table once its publish commits, and nothing
reads the local payload again, so keeping it doubled the storage and the
backup of every staged table. The publishing transaction does this, in order:
it flips the rows it sent or found already landed, verifies that every one of
those snapshots is on `main`, records the base in
`managed_tables.base_snapshot_id`, and deletes the rows it flipped, by their
ids. There is no setting for it. Published rows that an earlier version left,
and the marker of `adopt_base`, stay: the publish has not looked for their
snapshots, and nobody reads them.

- *A statement with an older snapshot* still sees the rows, as unpublished,
  and the earlier base. Vacuum keeps them for as long as it runs.
- *A crash or an error before the commit* leaves the rows unpublished, and the
  next publish reconciles them against the table's history (§4.3.1).
- *A restore of the database to an earlier point* brings back the rows that
  were unpublished then, and the same reconciliation applies. A restore of the
  database cannot bring back rows that are gone from the remote table: their
  backup is that table's snapshots.
- *A table without an attach row* (its identity is in its `WITH` options) has
  no place for the base except its newest published segment. Its published rows
  stay.
- *An attach row removed by hand* takes the base with it. Until this rule the
  published rows still named it. After a new `attach_table`, call
  `lakehouse.adopt_base`, or the table shows only its unpublished rows until the
  next publish.
- *An enrollment with an anchor* requires a table without a legacy publish. It
  asks for an empty ledger and, since extension 0.10, for a table without a
  published base. That also refuses a table whose published rows were removed
  with `ledger_drop_legacy_segments`, which was accepted before: enroll it with
  `enroll_managed_capture` and then `reenrol_managed_capture` at the lake's head.
- `count(*)` is answered from the ledger only while the table has no published
  base. The absence of published rows no longer shows that.

Rows of the certified path (`authority_id` set) are not touched: the
publication contract above decides when they may go. *(Superseded 2026-12-25:
until then published legacy rows stayed in the ledger, although §3.3 said that
the publisher deletes them.)*

**Legacy segments today (2026-12-04, #150).** The durable-claim contract
above is implemented only for BOUND segments (`capture_binding_id` /
`authority_id` set): `lakehouse.publication_claims` → `publication_attempts`
carry the authority and binding identity a claim needs, and legacy segments
have neither. A LEGACY segment (`authority_id IS NULL`) is published by
`publish_staged_core` with a TRANSACTION-scoped claim only — the per-table
advisory lock, `SELECT … FOR UPDATE` over the exact segment set, one append
commit, and the exact-cardinality in-row flip — and its accounting is the
in-row `(published, published_snapshot_id)` pair and nothing else; a
successful legacy publish therefore leaves `publication_claims` and
`publication_attempts` empty by design, not by omission. The same holds for a
relation that is NOT capture-bound but carries an authority-stamped candidate
row next to a legacy segment: `publish_staged` drains the legacy subset and
leaves the candidate pending for the certified path; a second publisher whose
REPEATABLE READ snapshot predates that flip loses with `40001` at the
`SELECT … FOR UPDATE` (could not serialize access due to concurrent update),
under READ COMMITTED it blocks on the advisory lock only while the first
publisher's transaction is open, and a publisher that starts after the flip
selects nothing and returns 0 — the flip's exact-cardinality check is defense
in depth, never the stale-publisher guard
(`fixtures/publication-claim-check.py`, `live_legacy`). On a relation that IS
capture-bound the legacy publisher refuses outright (`0A000` at
`open_write_session`), a legacy segment cannot be staged there in-band (the
insert trigger), and a segment restored from a dump is outside the bound
reader's visible set (the overlay is `capture_binding_id IS NOT NULL` rows
only): it stays unpublished, and with `auto_publish = on` the worker logs a
failure every cycle. Two gaps, tracked in #201 and closed by §4.3.2
(extension 1.33): (b) an unbound legacy
relation appending to the SAME remote table as a bound relation adds an
uncertified snapshot past the certified head, which latches the addition
chain incomplete and freezes the bound reader on its last certified pin with
the full overlay; (c) nothing reconciles a restored legacy segment on a bound
relation (unpublishable, unreadable, noisy). Since 1.33 the legacy publisher
refuses such a table before emitting, the worker's discovery skips
capture-bound relations, and `lakehouse.ledger_drop_legacy_segments` removes
the stranded rows (§4.3.2).

**Legacy publish protocol (design #195, implemented #196, 2026-12-07, #150).**
The contract
above — claim before network I/O, a stable operation marker on the remote
commit, a completion record after verification, reconcile before retrying —
is met for legacy segments in amended form by §4.3.1 below: the marker,
the verification-gated completion and the reconcile-before-retry elements
are delivered as written; the lease element ("a durable claim … before
network I/O", "a lease must survive the local transaction") is superseded
for legacy segments, because a SQL function cannot commit mid-call, so a
claim row could never be made durable before the I/O on the manual path
(`publish_staged`, `publish_table`). The catalog's own snapshot log is the
durable record instead: it is written before anything observable depends on
it, and every later publisher reads it before acting.

#### 4.3.1 Legacy publish protocol: content-derived operation marker

Implementation (#196): the marker and the per-attempt base check live
in `src/backend/access/lakehouse/core/pgdatalake-core/src/catalog/publication.rs`
and `session.rs` of the same crate
(`commit_append_marked`); the reconcile / emit / verify flow is
`publish_staged_core` in `publisher.c`; the acceptance is
`fixtures/legacy-publish-marker-check.py`.

The publisher's unit is the **segment set** it selects (`SELECT … FOR UPDATE`
over the exact unpublished legacy rows, as today). Three rules make a retry
of that set a no-op rather than a duplicate:

**The ledger scopes the marker.** Segment ids are ledger-local: every
database's identity sequence starts at 1, so one remote table shared by two
ledgers (two databases of one cluster, or two clusters) carries carriers
with overlapping ids. A carrier therefore names its ledger:
`pgdatalake.ledger-id` is the ledger's identity, a random 60-bit integer
the extension script mints once per database (1.32) into the configuration
sequence `lakehouse.ledger_identity_seq`, read through
`lakehouse.ledger_identity()`. Two databases of one cluster and two
clusters both get distinct ids, and a ledger keeps its id across restarts,
a base backup, `pg_upgrade` and dump/restore: `pg_upgrade` re-sets or
copies the sequence, and `pg_dump` carries a configuration sequence as
`setval`, over the fresh value the script minted. The identity has to be
made by the extension script, not by the first publish: a publish that
aborts, as an unknown outcome does, rolls back anything minted in its own
transaction, and the next publish would mint another identity and find
the first carrier foreign. (The reviews of #196 retired three earlier
forms: a hash of the cluster's system identifier does not survive
`pg_upgrade`; a table row minted by the first publish dies with that
publish; a table row made by the script is not carried by `pg_dump`
unless registered, and registered it collides with the copied row on
restore. And without the scoping itself, B's segment 1 reconciled against
A's carrier and B's rows were never emitted.) Every carrier the rules look
at is this ledger's; another ledger's carrier is never ours, whatever ids
it lists, and each ledger emits its own snapshots
(`fixtures/legacy-publish-marker-check.py`, scenario D).

Every install carries the identity, so every publish reconciles, stamps
and checks its base. Until the pre-release versions collapsed to 0.1
(2026-12-17) a database whose installed SQL lagged its binary (below 1.32)
had none: its publish ran the path this protocol replaced, and a server-log
line named the fix (Superseded, below).

1. **Reconcile before emitting.** After selecting the set, the publisher loads
   the table once and collects every snapshot reachable from `main` whose
   summary has a segment note (below) and this ledger's
   `pgdatalake.ledger-id`. A selected segment listed there **with its rows**
   was published by an attempt whose local flip never landed (crash after
   `commitTable`, or an unknown outcome, or a concurrent publisher): it is
   flipped to that snapshot — in the same transaction, with the
   exact-cardinality check — and dropped from the emission set. If the set
   empties, the publish is a flip only. "With its rows": the snapshot's
   digest of that segment, or of its group, matches the ledger
   row; for a snapshot stamped before those digests, the ledger's rows
   reproduce its input digest over its whole list. A snapshot that lists
   the id for other rows — a ledger rewound under its identity, below — is
   foreign for that segment, and the segment is emitted. The pass reads the
   ledger on a snapshot taken after the claim, so a segment committed while
   the publisher waited for the table's lock is judged with its rows.
2. **Marked commit.** The remaining set is emitted under a marker derived
   from its content, so any publisher of the same set derives the same
   marker. The input digest is SHA-256 over the sorted `(seg_id, octet_length
   (payload), sha256(payload))` triples, computed in SQL from the ledger
   rows of the segments the batch sent, once they are sent — legacy rows carry no stored payload digest, and
   the payload bytea of a ledger row is identical for every selector, so the
   digest is deterministic across publishers; its cost is one pass over the
   payload bytes, the same order as the emission read. The snapshot summary
   carries `pgdatalake.operation-id` (a UUID built from the digest's first 16
   bytes — the same 36-character form the bound transport stamps, so shared
   tooling may treat the key uniformly), `pgdatalake.input-sha256` (the
   hex digest), `pgdatalake.segment-ids` (the sorted ids, comma-separated),
   `pgdatalake.ledger-id` (the ledger identity) and, since 2026-12-17,
   `pgdatalake.segment-digests` (one 16-hex-digit digest per listed
   segment: the first 8 bytes of SHA-256 over its triple). The first two
   are the bound transport's keys (`catalog/commit.rs`); the others are
   new. `pgdatalake.segment-ids` and `pgdatalake.segment-digests` are the
   snapshot's **segment note**. It stays in every later `metadata.json`, so its size limits a batch: a batch takes as
   many segments as its note has room for, and a larger selection is published
   in consecutive sets. Up to 256 segments the note is the plain one just
   described, under 10 KB. Above that it is compact (2026-12-23):
   `pgdatalake.segment-steps` holds the first id and the steps between ids,
   equal steps in a row written once (`1001+1*3599+5`), and
   `pgdatalake.segment-group-digests` one digest per 16 segments, the first 8
   bytes of SHA-256 over their triples in id order. A compact note has a
   budget of 32 KB, which holds more than 18,000 segments with adjacent ids,
   and never more than 65,536. So an hour of one small commit a second is one
   snapshot. `segment_note.rs` writes and reads both, and gives rule 1 one
   model for all notes: groups of segments, each judged whole.

   A batch also ends after the segment that brings it to 256 data files, about
   32 GiB at the default file size; the next batch takes the segments left,
   under its own marker. A segment goes into one snapshot whole, so a snapshot
   can hold more than 256 files, and at most 512. Only a segment that needs
   more than 256 by itself can exceed that. The publish then fails before that
   snapshot's commit, and so does every retry until the files are larger. The
   error names what helps: a larger `target_file_size`, or larger row groups
   (`parquet_row_group_rows`, `parquet_row_group_size`) for a wide table whose
   files close at the writer's bound of 32,768 column chunks, whatever their
   target. Batches before a failed one are in the catalog already; the next
   publish reconciles them by rule 1.
3. **Every attempt checks its own base.** The legacy commit reloads the
   table on every attempt and derives its `main` assertion from that fresh
   base, so the check must run on every attempt — the first one included, not
   only after a `Conflict`. Before proposing, the commit inspects the base it
   just loaded, among this ledger's carriers only. A snapshot carrying BOTH
   this set's operation id and its
   full `input-sha256` means an earlier attempt of this set landed — return
   `AlreadyCommitted(snapshot)` and never commit again (both keys are
   compared, as the bound path does: the operation id is a 128-bit
   truncation of the digest, and matching it alone could adopt a foreign
   snapshot). An operation id match without the input digest, or without any
   of this set's segment ids listed, is unresolved — refuse, never adopt.
   Any of this set's segment ids present means a concurrent publisher covered
   part of the set — return `Overlap` and restart at rule 1 — except an id
   rule 1 found foreign for that snapshot: that snapshot carries other rows
   under the id, not this set's.
   Without the first-attempt check there is a window with no `Conflict` at
   all: attempt 1's reply is lost (`40003`, transaction aborted), attempt 2's
   rule-1 lookup still sees the old head, attempt 1 lands, and attempt 2's
   own load then sees attempt 1's snapshot as the head — asserting it holds,
   and the second copy commits on top of the first. Checking the base that
   the assertion is derived from closes it: the second carrier finds the
   marker on exactly the snapshot it would have built on. An unknown outcome
   (`40003`) is never retried in place: the transaction aborts, the segments
   stay unpublished, and the next cycle's rule 1 reconciles it by lookup.

After a successful commit (or `AlreadyCommitted`) the publisher reloads the
table, confirms exactly one snapshot carries the operation id and that it is
in `main`'s ancestry, and only then runs the flip (rule 4 of the contract:
completion after remote verification). The flip groups by target snapshot —
segments reconciled by rule 1 take the snapshot that already holds them, the
emitted remainder takes the new one — and keeps today's exact-cardinality
check per group. Last, a publish that used more than one snapshot, or found its only
one already landed, reads the table once more and names the base (§3.4). If
another client has moved `main` back and one of the snapshots is no longer on
it, the publish fails with `40001` and nothing is flipped: a reader at any
base would miss that snapshot's rows. The next publish finds the snapshots
that are on `main` by rule 1 and sends the other rows again. A
publish restarts at rule 1 at most 3 times on `Overlap` (a publisher that
keeps losing the race is an error, not a loop). The manual paths and the
worker share the core, so `publish_staged`, `publish_table` and the
`auto_publish` worker all get the protocol.

**The marker lives from the end of a batch's emission to its verify.** The
rows are sent first, because the files they fill can end the batch, and only
then is the marker armed for the segments sent. It is dropped after the verify — and on every other exit,
errors included. A publish that fails inside a caught subtransaction leaves
the transaction (and its write session) alive, and that transaction's own
commit would otherwise run under the dead marker: a copy-on-write or direct
snapshot stamped with segment ids that were never emitted makes the next
publish reconcile them as published and lose their rows. So the publisher
clears the marker on error, the write session drops it whenever a commit
fails, and refuses a commit that carries deletions under a marker at all (a
marked commit is by construction an append).

What this guarantees: no segment's rows are committed into `main`'s ancestry
twice. A segment a reachable snapshot of this ledger carries with its rows
is never re-emitted; a commit whose base already carries the marker, or any
of its segment ids for the same rows, is never made; a carrier of another
ledger is never mistaken for this ledger's. One bound: segments under one digest
are judged together, so a segment that recovery kept beside a lost one of its
group is emitted again. That is up to 15 segments for a compact note, the
whole list for a snapshot stamped before the digests existed, and none for a
plain note
([module 03](modules/03-managed-visibility.md#a-ledger-rewound-under-its-identity-2026-12-17)).
That holds across a crash between `commitTable`
and the flip, an ambiguous commit outcome, two publishers of the same table,
a segment set that grew between an unknown outcome and its
reconciliation (rule 1 flips per segment), and two ledgers sharing one
remote table (each emits independently). Two boundaries follow from the
scoping. Two ledgers on one remote table are two publishers with two read
views: a staged table reads its own published base plus its own unpublished
delta (§3.4), so ledger A does not see ledger B's rows until A publishes
again and its base moves past B's snapshot. And the identity scopes
reconciliation, it does not deduplicate ledgers — with one consequence for
copies: a database copied by template or restore carries its source's
identity and is therefore the same ledger to the protocol. That is right
for a migration (the source is decommissioned: the copy reconciles each
segment it holds against the source's carriers and never re-emits it) and wrong for a fork that
will publish to the same remote table while the source lives: the fork's
copy of the source's unpublished rows reconciles against the source's
carriers (same content, correctly not re-emitted), but rows staged in both
afterwards collide under one identity. Since 2026-12-17 a colliding segment
whose rows differ meets a foreign carrier and is published (the paragraph
below); one whose rows match the other publisher's byte for byte, under the
same ids, is still reconciled against it and silently dropped. Rotate the fork's identity before it publishes:
`SELECT lakehouse.ledger_identity_rotate()` (scenario D's last step pins
that a rotated identity publishes as a new ledger). Object PUTs may still repeat —
the orphan-objects crash row below stands — they are unreferenced and never
committed. Bound: reconciliation sees the snapshots still in the table
metadata; the fork expires no snapshots today, and any future expiry (fork
or catalog side) must run after reconciliation of that table's open
publishes, one that is still running included.

A segment id alone does not make a carrier ours (2026-12-17). A ledger
whose history was rewound under its identity (an archive restore, or a
promotion that lost the tail of the WAL) issues the lost stretch's segment ids again, to other rows, while
the lost stretch's carriers stay in the catalog. Rule 1 therefore maps a
segment only to a carrier whose digest of that segment's group this ledger's
rows reproduce; a carrier stamped without such digests is judged by its input
digest over its whole list. A
segment that does not match is emitted, and rule 3 skips that id of that
carrier, never its other ids. A segment recovery kept beside one it lost
from the same carrier still reconciles to it unless they share a digest
([module 03, "A ledger rewound under its identity"](modules/03-managed-visibility.md#a-ledger-rewound-under-its-identity-2026-12-17);
scenario K). Until 2026-12-17 rule 1 matched by ledger and segment id
alone, and such a segment was flipped published without being sent.

After a successful commitTable, the publisher records
`(segment → published snapshot-id)` IN THE SEGMENT'S DELTA ROW
(D1-rev: the ledger is columns, not a file — same crash durability as
the delta itself). "Published" is the only state under which a segment
may be deleted. Crash windows:

| Crash | State | Recovery |
|---|---|---|
| before PUTs complete | segment unpublished, nothing remote | replay delta; publish later |
| after PUTs, before commitTable | orphan objects, no snapshot | publisher retries commitTable with fresh plan; orphan PUTs are unreferenced (doc 08's orphan rule: provable-unreachability or age-based GC, never eager) |
| after commitTable, before the delta row's published-columns UPDATE | snapshot exists, ledger columns stale | the next publish's rule 1 (§4.3.1) finds the segment in the snapshot's segment note (§4.3.1) with its rows, by the digest of its segment or of its group, flips it to that snapshot, and emits nothing (`fixtures/legacy-publish-marker-check.py`, scenario A) |

#### 4.3.2 Legacy segments beside bound relations: the two remaining gaps (#201)

Designed 2026-12-08 (#209) and decided the same day: the refusal, the
discovery skip and `drop` are implemented (extension 1.33); `reclaim` is
deferred until a restore procedure needs it. Both gaps come from one
asymmetry: a bound reader certifies what it reads against
`publication_claims`/`publication_attempts`, and a legacy segment has no row
there and never will.

**Gap (b), an uncertified carrier on an enrolled table — the mechanism.**
`get_managed_read_additions` walks the pins oldest to newest with a sticky
`complete` flag: each pin needs exactly one attempt whose `expected_parent` is
the pin before it, whose claim verified at that snapshot, and whose members
hash to the claim's input digest. A legacy carrier has no attempt, so at its
index `complete` clears and every NEWER pin — certified or not — reads
`Unknown`; `select_compatible_pin` then stays on the last certified pin BELOW
the carrier. From then on every bound publish lands in the overlay only, up
to the managed read's visible-segment limit (16384), past which reads fail
with `54000`; and the legacy writer's rows are never visible to the bound
reader, because the reader plans exactly the certified pin's manifest list
plus its own overlay.

**That freeze is the contract failing closed, not a defect to heal.** A
certified pin is the full cumulative Iceberg state: the bound writer builds
every snapshot on the fresh base and carries the base's live manifests
forward, so the certified pin the reader would advance to across a legacy
carrier CONTAINS that carrier's rows. Stepping over the carrier — tempting,
since §4.3.1's marker makes it recognizable (`pgdatalake.ledger-id`) and it
can hold no bound member — would serve uncertified rows as a certified read,
which is the one thing the enrollment promises never to do. It is therefore
not proposed; the marker serves the legacy protocol alone.

What closes the gap is prevention, with an honest statement of recovery:

- **Refuse the poisoned target.** The legacy publisher loads the table
  before emitting; if `main`'s ancestry carries any snapshot stamped by the
  bound transport (`pgdatalake.operation-id` with
  `pgdatalake.input-sha256` and no `pgdatalake.ledger-id`), it refuses with
  `0A000` naming the table: a table certified transports write to is not a
  legacy target. The check is local to metadata already loaded, so it holds
  across databases and clusters. It fails closed — a table that was once
  bound stays closed to legacy publishes for as long as its certified
  history — the transport's stamps — is retained (the fork expires no
  snapshots), which is the safe side of the trade. The window it cannot
  cover is a freshly enrolled table the transport has not yet written to:
  there is nothing to detect until the first certified publish, and a legacy
  publish there freezes the reader as above.
- **Recovery is not offered today, and this design does not invent it.**
  Enrollment takes one anchor per binding and requires an empty source
  ledger and no published base (`enroll_managed_capture_with_anchor`), so there is no
  re-anchoring above a poisoned edge. A poisoned table is recovered by
  copying its rows into a new table, or by an owner's decision to accept
  the uncertified history — for which an audited re-anchor would have to be
  designed first. Writers this fork cannot refuse (other engines, pre-1.32
  binaries, this fork's direct mode) keep today's behavior: their carrier
  freezes the certified reader exactly as before.
  *(Superseded 2026-12-19 in part: an owner's decision to accept the
  uncertified history is now a procedure for a bound table.
  `lakehouse.reenrol_managed_capture` enrols a drained table again at the
  lake head the operator attests and carries its read grants, leaving every
  row where it is ([04b, "A lost tail on a bound table"](modules/04b-scoped-send-admission.md#a-lost-tail-on-a-bound-table),
  stage 4). It is not an online re-anchor.)*

**Gap (c), a restored legacy segment on a bound relation.** A dump or a
physical copy can put `authority_id IS NULL` rows back into the ledger of a
relation that is capture-bound — unpublished ones (enrollment refuses them,
so only a copy can) or published ones (their rows already sit in a carrier
in the table's ancestry). Both are invisible to every reader: a bound
relation always takes the managed cut, whose overlay is
`capture_binding_id IS NOT NULL` rows only. Unpublished ones are
unpublishable too (`0A000` at `open_write_session`), and with
`auto_publish = on` the worker's discovery selects them every cycle and logs
a failure line every cycle. Three pieces:

- **Discovery skips them.** The worker's selection excludes relations under
  bound capture; the refusal stays for the manual paths, where the operator
  sees it once.
- **`lakehouse.ledger_drop_legacy_segments(target regclass)`** deletes every
  legacy LEDGER row of the bound relation, published or not — rows no
  reader can see — reports each one and returns the count. It removes local
  accounting only: data a published legacy row already put in a carrier
  stays in the table's history (it is the uncertified history discussed
  above). Superuser or the relation's owner.
- **`lakehouse.reclaim_legacy_segments(target regclass, dry_run boolean)`**
  — deferred, not implemented. Its design, for when a restore procedure
  needs it: re-insert the payload rows of each UNPUBLISHED legacy row
  through the relation's own insert path — so WAL capture binds them as new
  segments, published by the certified path like any other insert — and
  delete the legacy row, in one transaction per segment under the table's
  publish advisory lock (the publisher's own serialization), re-reading the
  row under the lock before acting on it: two concurrent runs cannot both
  re-insert. A failure leaves that segment's rows in place. It never
  touches a published legacy row: those rows are already in the table's
  history, and re-inserting them would publish a second copy; they belong
  to `drop`.

`drop` is operator-invoked, never automatic, and an explicit exception to
§4.3's "Published is the only state under which a segment may be deleted":
it deletes rows that are invisible to every reader of a bound relation
(`reclaim`, if ever built, would be the second: an unpublished row deleted
only in the transaction that re-inserts its rows).

**What is not proposed.** Stepping over legacy carriers in the certified
walk (above). A synthetic authority for legacy segments (#150's option a) or
a second ledger (option b): both would make legacy publishes certified,
which no requirement asks for — §4.3.1 already gives them a durable,
ledger-scoped protocol of their own — at the cost of a schema and an upgrade
path. If certified legacy data is ever wanted, re-insert through the
capture, as `reclaim` does; do not certify a restore.

**Decided (2026-12-08).** The legacy publisher refuses certified tables —
with the heal withdrawn, the only thing that keeps this fork's legacy writers
from freezing a bound reader; `drop` lands, `reclaim` waits for a restore
procedure that needs it. The refusal is `0A000` with the table named, raised
before anything is emitted (`pg_datalake_write_certified_target`: one table
load, `main`'s ancestry scanned for both digest keys without the ledger
key), and again on EVERY attempt's freshly loaded base inside the commit
(the marked commit's own rule-3 closure, as a dedicated commit failure that
the publisher reports with the same `0A000`): a bound publish that lands
between the publisher's check and the commit's Conflict replan is found
before a legacy carrier can commit above it. Two consequences are accepted as-is.
The publisher's check costs one extra table load per publish (per restart).
And the discovery skip covers gap (c) only: an UNBOUND legacy relation
pointing at a table another relation certified-writes to (the gap-(b)
shape) is still selected and fails with the refusal at each attempt, with
the backoff of any failing table from extension 0.6 — a failure line and a
row on `lakehouse.publication_status` that demand operator action, honest
rather than silent, since no local state says that remote table is
certified; a legacy-only relation poisoned that way can neither publish nor
use `drop` (which needs a capture-binding state row): copy-out per the
refusal's hint is its exit. The discovery skip is pinned by
`lakehouse.legacy_publish_pending(regclass)`, the worker's own predicate;
the refusal by `fixtures/legacy-publish-marker-check.py`, scenario J (a
legacy carrier is no certified stamp; one snapshot stamped by the bound
transport is) and, per attempt, by a unit test on the commit's base.

### 4.4 Idempotency law

Publish of a segment must be **idempotent-or-additive**, never
duplicating rows. Mechanism (§4.3.1): a publish batch stamps the
snapshot summary with a note of the segment ids it carries and digests of
their content, under a content-derived operation id; before
emitting, the publisher checks the snapshot summaries reachable from
`main` for the selected segments. Found with its rows: flip the ledger row
to that snapshot, emit nothing. Not found, or found for other rows: emit. The marker belongs to the
snapshot independently of how segments map to files. Concurrent-publisher protection:
the per-table advisory lock, then §4.3.1's rule 3 — the second committer
checks its own freshly loaded base before proposing and usually finds the
winner's marker or segment ids there without a 409; should the winner land
in the check→commit window, the catalog's serializability returns 409 and
the re-plan runs the same check.

### 4.5 Semantics impact on doc 07 (recorded as spec amendments once implemented)

- §2 commit protocol gains a staged variant: commit = WAL fsync +
  in-memory visibility; remote commit moves to the publisher. The
  AssertRefSnapshotId conflict check moves with it (append retry-safe).
- RR/SERIALIZABLE conflict semantics (M3): unchanged for reads; write-
  write conflicts between two PG transactions remain PG's own (no
  remote round-trip was ever involved pre-commit).
- Time travel: unpublished deltas are NOT time-travel-addressable
  (they are not snapshots yet) — documented: `FOR TIMESTAMP/VERSION`
  sees published state only.

## 5. C — background compaction (doc 08's optimizer as a service)

Doc 08 already specifies `lakehouse.optimize` (analyze/plan/exec),
bin-pack + sort + delete-application, minor/major tiers, snapshot
isolation, optimistic commit. This doc adds the **always-on trigger
layer** and the adaptive policy, not a new executor:

- Runs in the publisher worker's spare cycles (same process model, one
  worker class), or as a second worker when publish pressure is low.
- **Qualifying criteria v1 (rule-based, all measured, off by default
  until validated):**
  | Signal | Threshold (initial) | Action |
  |---|---|---|
  | small-file ratio (doc 08) | > 0.5 | bin-pack minor compaction |
  | deleted-record fraction per file | > 20% | rewrite (apply deletes) |
  | file count per table | > 2× target count | bin-pack |
  | unreferenced-object age | > GC grace (doc 08) | orphan GC (proof-first) |
- **Adaptive policy (the "ML" ask, scoped honestly):** v2 learns
  per-table write burstiness, DML mix, and compaction cost/benefit from
  the stats the optimizer's analyze mode already collects (cardinality,
  skew, layout correlation, file counts) and tunes the thresholds per
  table — a feedback controller over measured quantities, not a model
  guessing them. Any fancier model (predicting access patterns for
  pre-compaction/clustering) is explicitly OUT of scope until v1
  thresholds are validated against real workloads — recorded so the
  "ML-based" ambition stays honest and reviewable.
- Safety inherits doc 08 in full: snapshot isolation, optimistic commit,
  never removes objects without proven unreachability, observable
  outcomes in exec mode.

## 6. D — read caching

### 6.1 Layer 0: what PG already does

Buffer management, temp-buffer churn, planner caching stay untouched.
The lakehouse layer adds:

### 6.2 Layer 1: immutable-bytes block cache (the big win, and the safe one)

**2026-12-30 · Effective capacity.** Fork and stock FDW register
`lakehouse.cache_max_bytes_kb` in the shared reader settings. A PostgreSQL
assignment changes the Rust payload limit in that backend, including
`SET LOCAL`, rollback, reset and worker startup. The default remains
256 MiB, with a range of 0 to 4194304 kB. A decrease releases the least
recently used entries immediately. Increasing the limit cannot resurrect
them. An outstanding fill must observe the limit when it inserts.
Keep existing counters, live readers, handle identities and scope-drop
registrations intact. No resize grants access beyond §6.2.


**Decision D3.** Keep immutable bytes in a capacity-bounded process-local
cache. Network keys include the open storage handle, object key and byte
range. Clones share the handle identity. A fresh handle re-establishes
access with the object provider on its first read of a key or range.
*(Amended 2026-12-24: a recent check of stored metadata may stand for that
read, [spec 23 §6](23-reader-reuse.md#checks-that-count-for-a-while--2026-12-24).
2026-12-27: so may one of a data file, where a superuser sets
`lakehouse.parquet_validation_ttl_sec`, [spec 23 §6](23-reader-reuse.md#checks-of-data-files-that-count-for-a-while--2026-12-27).)*
PostgreSQL permission checks authorize use of a SQL relation. The object
provider makes its own access decision for the mapped credential. The
local filesystem test profile keys entries by its configured root.
[Read enrollment evidence](modules/06b-scoped-read-handoff.md#remote-byte-cache-authorization)

Concurrent misses for one immutable key may complete separate requests.
Count every completed fetch and charge the resident copy once. Skip empty
and oversized entries before making a cache copy. Capacity accounts for
resident payload bytes. Key and entry overhead and eviction cost still
need a separate process memory and latency budget.

Any positive limit enables caching. Zero evicts blocks, retires cached
Parquet descriptors and bypasses whole-object and ranged block reads.
Hits, misses and fetched bytes keep their previous totals. Existing
descriptor pins remain charged until released. Zero also bypasses
validated Parquet range reuse and automatic metadata reuse while leaving
their separate budgets in place. The Parquet reader retains its per-open
read-ahead window in either mode.
[Upgrade from two settings](modules/02j-settings-guide.md#block-cache-upgrade)

Reuse a client within an authorized execution when the provider and object
scope match. The unbound read path does so behind `lakehouse.reuse_scope`
(2026-12-05, on by default since 2026-12-06, [spec 23](23-reader-reuse.md)
§4 and §9): scans of one table inside one statement share one observation
and one storage handle. Behind `lakehouse.skip_file_head`, also on by
default ([spec 23](23-reader-reuse.md) §5 and §9), a Parquet open sends no
HEAD: the manifest's length places the footer and the first range's
response must confirm it. Cross-execution or disk reuse requires an
independently approved authorization epoch, invalidation on provider policy
changes, object identity or version, and a verified retention window.
Measure live request counts, resident memory and exact result digests before
enabling wider reuse. Treat cache files as table data and restrict their
directory to the service identity.

**Automatic policy (2026-12-13).** Supersedes the disabled trial below.
Keep D3 and the existing handle LRU. On direct S3 only, automatic reuse
requires each new handle to read a fresh prefix successfully (D3 has the
exceptions of 2026-12-24 and 2026-12-27). Use one
byte by default and always for metadata. [Module 21a](modules/21a-instance-ranges.md#choosing-the-validation-range)
allows an explicit 2 KiB prefix on eligible data objects larger than
2,048 bytes. The validator and length must match. No usable validator means
ordinary handle reuse. Files evicted from the validated range budget can
spill to one private anonymous temporary file. See [spec 23](23-reader-reuse.md#automatic-policy-2026-12-13).
The earlier trial used a bodyless response that needs separate deployment
qualification. The new default requires actual data access instead.

**Superseded qualification amendment (2026-12-13).** D3 still governs the block cache.
[Spec 21 §6.5](21-cache-performance-plan.md#65-proposed-reuse-of-parquet-data-ranges)
adds an independently budgeted, administrator-only trial for direct S3
Parquet reads. Retain immutable bytes in backend memory at most until
eviction, explicit purge or backend exit. A new handle must prove access
again even for an exact range hit. Keep it disabled on unqualified stores.
No file tier or sharing between backends is enabled by this amendment.

**Closed handles (2026-12-12).** A remote handle's entries are dropped when
the last clone of the handle goes. Until then they stayed until capacity
evicted them, although no later statement could read them: in the matrix
record's baseline bound cells every statement at SF1 left 17.8 MB resident,
none of it read again, and the resident set grew by that much with each of
the cell's six attempts; at SF10 it stood just below the cap from the second
statement on ([matrix record](modules/fixtures/q35-request-geometry-matrix.json),
the baseline cells' `cache.used_bytes_after`). The hit, miss and fetched counters
do not change when they are dropped: nothing is read. A local profile's
entries, keyed by its configured root, are shared by every handle opened on
it and stay. The cache-counters fixture checks that both statements return to the
initial resident byte and entry counts. The [receipt](modules/fixtures/cache-closed-handle.json)
compares a release baseline with a debugoptimized build of the change.
It measures cache residency and counters only. The unit test records a
miss, a hit and nonzero fetched bytes before removing the scope so a
counter reset would fail the test.

The same lifetime applies to independently constructed Rust block caches.
A remote scope tracks only caches that accepted its entries, through weak
references. Dropping a handle must neither create the global cache nor
choose its capacity. A cache can disappear before the handle. A handle
can outlive any number of transient caches without retaining their data.
[Scoped cache tests](../../src/backend/access/lakehouse/core/pgdatalake-core/src/cache.rs) ·
[Initialization order](../../src/backend/access/lakehouse/core/pgdatalake-core/tests/cache_init.rs)

### 6.3 Layer 2: metadata cache

Catalog metadata.json, manifest lists and manifests use the immutable
byte cache described in §6.2. A new remote handle establishes provider
access before reuse. Local planning and explain-only initialization keep
plain EXPLAIN free of origin I/O in the serving configuration. Upper
COUNT delays origin access until the first row is demanded.

Across statements (2026-12-06, [spec 23](23-reader-reuse.md) §6), behind
`lakehouse.reuse_metadata = validate` (originally default `off`, now `auto`): a per-backend store
keeps a metadata object's bytes with the `ETag` the provider served them
with, keyed by the storage authority of the handle that fetched them (a
digest), its bucket and its key, and capped by `lakehouse.reuse_max_bytes`.
"A new remote handle establishes provider access before reuse" is kept as
it was: the handle's first read of a stored object is a one-byte
conditional GET, and the stored bytes are served only on its 304; a 401,
403 or 404 fails closed and drops the entry. *(Amended 2026-12-24: for a
uniquely named `metadata.json` and manifests an earlier check counts within
`lakehouse.metadata_validation_ttl_sec`, spec 23 §6.)* The validated bytes are then
kept under the handle in the block cache of §6.2, so the handle's later
reads of the object are hits. Explicit `validate` works even with
`lakehouse.cache_max_bytes_kb = 0`. At zero nothing is kept under the
handle, and every read of a stored object that no earlier check covers
needs its own probe. `metadata.json`
is the pointer's target and may be served under its name with new content:
with the setting off it is never read from the block cache but fetched on
every read, as the scan path always read it; with `validate` a statement's
handle may serve it to a later scan of the same statement, which observes
one snapshot ([spec 23](23-reader-reuse.md) §6). With the setting off
nothing crosses a statement. Bound reads do not use the store.

### 6.3a Layer 2a: parquet page indexes + bloom filters through the same cache (parquet ≥ 60)

**Scope decision (2026-11-21, after the parquet/arrow 60.1.0 bump).**
arrow-rs 60 exposes the page-index machinery as first-class building
blocks (`PageIndexBuilder`, `PageIndexProvider`, separate page-index
decoding in 60.1, external/cached page indexes, and the
`ParquetPushDecoder::scan_plan` read-ahead planner). These bytes are
IMMUTABLE per file path — the §6.2 no-invalidation law covers them with
zero new mechanism. Alignment:

| Capability (parquet 60/60.1) | Fork slice | Notes |
|---|---|---|
| Ranged `ChunkReader` over the BlockCache — footer + column-chunk reads fetch ranges, not whole files | **P0b** (next) | the 13-review perf #1 fix; cache-backed so EXPLAIN is genuinely GET-free |
| Page indexes fetched once and cached per (path, index-range) | **P0b2** | selective scans then prune PAGES (not just row groups) using cached indexes + §6.2's keying; range-request planning via `scan_plan` |
| Bloom filters (eq-predicate pruning) | **M4, writer-gated** | parquet bloom filters only exist if the WRITER emits them — enabling is a writer-format decision (§6.5 below) with a downstream-decoder gate |
| ALP floating-point encoding | **M4, writer-gated** | compact lossless fp; ENABLE only after PyIceberg with Arrow and Iceberg Java decode ALP files byte-identically (60's ALP is new — downstream-reader validation is the precondition, not the default) |
| INT96 legacy timestamp statistics conversion (60.1) | passive win | relevant to FK/legacy imports later; no fork work |

Keying rule for both new byte classes: same
`(warehouse-scope, path, range)` key as §6.2 — page indexes and bloom
filters are byte ranges of the SAME immutable file, so they inherit the
no-invalidation law and the LRU. No second cache, no new eviction
policy, no stats table: the "metadata/stats cache" the reader needs IS
the block cache plus the decoder's in-memory structures.

Deliberately NOT pursued: a persistent statistics/index side store
(duplicating what the parquet footer + page indexes already carry,
requiring its own invalidation story). If measurement ever shows cached
page indexes insufficient (huge tables, tiny selective slices), that is
a re-design conversation — recorded here so it doesn't grow silently.

### 6.4 Layer 3: result cache (explicitly LAST, and smaller than it sounds)

A per-instance result cache (query → rows) is only sound when keyed by
(query identity, pinned snapshot id, catalog state), and PG's executor
caches nothing cross-statement by default for good reason. Scope it to:
prepared-statement-level reuse of scan results for repeated identical
scans of a pinned snapshot, capped by memory, invalidated by ANY new
published snapshot on the table (cheap check: snapshot id compare).
If the invalidation cost or staleness risk outstrips the benefit in
measurement, this layer is dropped — recorded here so the ambition
doesn't silently become a correctness hazard.

### 6.5 Migration guardrails from the parquet/arrow 60 bump (2026-11-21)

- arrow/parquet release in LOCKSTEP (same version number). Cargo's
  semver ranges allow mixed resolution (parquet 60 + arrow 54) — both
  are pinned to the same version in Cargo.toml; future bumps must move
  them together.
- `object_store` is NOT lockstep-bound with parquet (we own our StorageIo
  and don't enable parquet's object-store feature) — BUT the bump is
  SECURITY-motivated now, not feature-motivated: `cargo audit` on our
  lock reports RUSTSEC-2026-0194 + RUSTSEC-2026-0195 (quick-xml 0.37.5
  via object_store 0.11 — quadratic parse time and unbounded
  namespace-allocation DoS in S3 error-XML parsing; reachable through
  operator/user-configured S3 endpoints), and the advisory fix shipped
  in object_store **0.14.1** (quick-xml 0.41) only. PROMOTED to
  next-up (first slice after the parquet-60 PR): the 0.11 → 0.14
  migration touches StorageIo for real — 0.13 moved `get`/`get_range`/
  `head` to the `ObjectStoreExt` trait and replaced `copy`/`copy_if_not_exists`
  with `copy_opts`; 0.14 adds CRC64NVME checksums, LocalFileSystem
  reliable writes (close error checking + opt-in sync), read timeouts,
  coalesced contiguous ranges, reqwest-optional/pluggable-crypto, Azure
  CPK + delegation-key SAS caching, and S3 dual-stack endpoints. `cargo
  audit` joins the CI Rust checks with this bump.
- Rust toolchain floor for arrow-rs 60 is 1.88; we pin 1.100.0
  (rust-toolchain.toml) — bump toolchain only in a noted commit.
- Writer-gated encodings (ALP, bloom filters) follow the v3-conformance
  rule: no file-format capability ships until PyIceberg with Arrow and
  Iceberg Java decode it byte-identically (the oracles of
  [the rules](RULES.md), section 8).

### 6.6 Metadata elision for trivial aggregates (planned — P0b4)

**2026-11-21 qualification update.** The [execution-time COUNT contract](16-release-reassessment-and-scale.md#count-must-be-computed-at-execution)
supersedes plan-time literal counts and the assumption that an empty published
ledger proves a staged-only table. **Gates landed 2026-11-21:** slices A and C
are REMOVED from the build (FDW upper Const path unwired; managed planner hook
deleted with count_elision.c). The successor must compute at execution — plan
descriptor without an embedded count, snapshot resolved per execution, delete
and schema eligibility re-proved per execution, and a same-session visible-row
fallback for FDW counts when manifest counts cannot serve the query. Slice B
(`row_count` ledger column) stays. Treat footer extrema as
bounds unless their exactness and row visibility are proven. The mechanism
table below records the original design and its planned slices.

COUNT(*), MIN(col), MAX(col) over a pinned snapshot are answerable from
bytes we ALREADY cache (§6.2 footers carry exact per-row-group num_rows
and per-column min/max; manifest entries carry exact per-file
record_count). The RangedReader makes those bytes cheap; what is
missing is a PLANNER-level fast path — today the executor still
iterates every row (the 28.8M-row count(*) measured ~12 min at SF=10,
2026-11-21, entirely in row transport, zero of it in fetch).

Elision rules — NEVER fabricate; fall back to the normal scan on any
uncertainty:

| Case | Elidable? | Mechanism |
|---|---|---|
| COUNT(*), pinned snapshot eligible for manifest counting | exact | With no delete tasks and no required Parquet schema validation, sum the manifest record counts over the snapshot's live files. |
| COUNT(*), evolved scoped FDW pin | footer validation required | Open each live file in the pinned session and validate its physical fields, including when there are no deletes. Count visible rows through the same reader. |
| COUNT(*), our COW tombstones (slice 28) | exact, trivial | the commit REWRITES affected files — the new snapshot's record_counts are already delete-adjusted |
| COUNT(*), MoR position deletes | exact | per file: num_rows − \|positions\|; positions live in the delete file (small, read at scan time anyway) |
| COUNT(*), equality deletes | only when disjoint | footer min/max proving no row can match the deleted tuple elides the file; otherwise full scan |
| MIN/MAX, no deletes | exact | combine cached footer per-file stats (min of mins / max of maxes) |
| MIN/MAX, pos-deletes overlap the extremum | bounded verify | read the affected file's column chunk once (cached) to confirm; if the extremum row survived, footer stands |
| staged overlay (own writes) | exact, cheap | ledger `row_count` column at capture time (COUNT); staged payloads parsed for min/max (few rows; capture-time per-column summaries as the later O(1) form) |
| concurrent publisher commits S+1 | consistent | manifests are immutable per snapshot — elision reads the PINNED snapshot's manifests, the same AssertRefSnapshotId semantics as row reads |

Mechanism slices — FDW and MANAGED tables take different routes
because Postgres has no TableAM aggregate hook (GetForeignUpperPaths
does not fire for AM scans):

| Slice | Covers | Mechanism |
|---|---|---|
| A (FDW) | foreign tables | GetForeignUpperPaths + PlanForeignScan: one-row upper path resolved at execution. Use eligible manifest record counts or count visible rows in the resolved session. |
| B (ledger) | both | `row_count` column on lakehouse_delta_segments, capture-time exact — staged overlay input for COUNT; schema rides the next extension-version bump |
| C (managed) | `USING lakehouse` tables | planner_hook (RULES §3 allowlist) detects trivial aggregates over AM tables and substitutes a one-row plan from manifests + ledger; AM scans cannot be elided from inside the AM (no hook) |
| D (MIN/MAX) | both | needs footer-stat FFI (scan-level per-column min/max from cached footers); pos-delete extremum verification per §6.6 rules |

## 7. Prerequisites & rollout (refined 2026-11-20 — verified against code)

### 7.0 Status snapshot (what exists today vs what this doc needs)

| Prereq facility | Status (verified 2026-11-20) | Blocks |
|---|---|---|
| own-writes overlay + tombstones (file, abs-row) | ✅ slice 28 (`tableam.c` LakehouseWriteEntry, tomb_files) | A, §3.4 |
| manifest rewrite + overwrite commit + liveness retry | ✅ slice 28 (`snapshot_write.rs`, `session.rs commit_append`) | B |
| user-mapping credential path (publisher needs it too) | ✅ slice 26 (`attach_table`, postgres_fdw model) | B |
| typed row staging (BatchWriter row-JSON push) | ✅ slices 24/26 (`writer.rs`) | A, B |
| **ranged/partial object reads** | ❌ `storage.rs get_bytes` fetches whole objects only | D (block cache), 13-review #2 |
| **File emission** | Two sizing heuristics and a segment-end flush at the review baseline. See [05d](modules/05d-parquet-emission.md) for convergence. | G3 |
| **`lakehouse.*` GUC surface** (write_mode, publish_max_lag, cache dir/size) | ❌ zero lakehouse GUCs exist | everything configurable |
| **DV write mode** (doc 14 V3: Puffin emission, DV manifest entries, `format_version` at create_remote) | ❌ read-only DV support (V1/V2) | staged DML (D2's second phase) |
| **background worker infra** (publisher/compaction worker class, work queue) | ❌ none (doc 08 M4 unstarted) | B, C |
| **per-table advisory-lock + published-snapshot ledger** | ❌ none | B (§4.4 idempotency) |
| sanitizer/coverage CI tiers (doc 10 §1a) | ⚠️ spec'd, workflow jobs not yet added | confidence, not function |

### 7.1 Dependency DAG

```mermaid
flowchart LR
    P0[P0 ranged reads
+ block cache core] --> R1[R1 metadata +
block cache]
    P1[P1 writer rollover
knobs] --> R2[R2 staged INSERT mode]
    P2[P2 GUC surface
write_mode et al] --> R2
    P3[P3 delta store +
WAL rmgr] --> R2
    P4[P4 publisher worker
+ ledger + locks] --> R2
    R2 --> R3[R3 DV write mode
doc 14 V3]
    R3 --> R4[R4 staged DML
publisher-merged rewrites]
    P5[P5 optimize trigger
layer] --> R5[R5 compaction
as-a-service]
    P0 --> P5
    R4 --> P5
    R1 --> R6[R6 result cache
only if measured]
```

### 7.2 Prerequisite slices (each TDD, each independently mergeable per RULES §1a)

| Slice | Deliverable | Acceptance (test-first) | Unblocks |
|---|---|---|---|
| **P0** | `storage.rs get_range(path, offset, len)` + footer-driven reads (parquet metadata tail, then column chunks); block cache layer behind StorageIo keyed `(warehouse, path, range)`, LRU, 0700 dir | byte-identity vs `get_bytes` on the S3/local fixtures; range-count assertions on a fixture table (EXPLAIN/LIMIT GET counts — 13-review perf #1 metrics); cache eviction under size cap; NO invalidation path (immutable-path law, §6.2) | R1, P5 |
| **P1** | Shared output-byte policy, codecs and group limits ([05d](modules/05d-parquet-emission.md)) | Compare file vectors at equivalent ownership cuts and independently read rows and footer metrics | R2 |
| **P2** | GUC family `lakehouse.*` registered via **`DefineCustom*Variable` in `_PG_init`** (the extension seam — NO core edit; supersedes the earlier `guc_tables.c` allowlist route, RULES §3 note): `write_mode`, `target_file_size`, `publish_max_lag`, `delta_dir`, `cache_dir`, `cache_max_bytes_kb` | negative tests (invalid enum rejected), postmaster-restart persistence, `SHOW`/`ALTER SYSTEM` round-trip | R2 |
| **P3** | delta store as a POSTGRES TABLE (`lakehouse_delta_segments`: relid, payload bytea (typed batch), staged_at, published bool, published_snapshot_id) — durability by ordinary INSERT inside the committing txn (D1-rev, §2a); no rmgr, no segment files, no ledger file | **crash tests**: kill-9 after COMMIT-ack → the delta row IS restored by PG recovery → read-your-writes identical post-restart; publisher UPDATE visibility tests; autovacuum on the delta table does not touch unpublished rows (fillfactor + prune tests) | R2 |
| **P4** | publisher bgworker (dynamic worker, per-table advisory lease), emission via P1, idempotent publish — ledger state lives IN the delta row (`published`, `published_snapshot_id`, §2a) | the §4.3 crash-window table AS tests (kill at each boundary); duplicate-publish no-op test; 409 retry re-plan test; lag enforcement (proposed `publish_max_delay`, spec 17 §4; `publish_max_lag` is the cycle interval) | R2 |


Ordering law: **P0 → P1 → P2 → P3 → P4** is the staged-INSERT critical path
(P0/P1/P2 are parallelizable); R3 (doc 14 V3) can proceed in parallel with
P3/P4 since it gates only R4. No slice starts before its acceptance test is
written and failing (RULES §8).

### 7.3 Rollout steps (unchanged targets, now with prereq bindings)

| Step | Ships | Requires |
|---|---|---|
| **R1** metadata + block cache (read-side win, zero semantics) | 6.2/6.3 | P0 |
| **R2** staged INSERT mode (off by default) | §3, §4 | P0–P4 |
| **R3** DV write mode | doc 14 V3 | independent of R2 |
| **R4** staged DML via DVs + publisher-merged rewrites | §3.5 second phase | R2 + R3 |
| **R5** compaction-as-a-service | §5 | P5 (P0, R4 recommended) |
| **R6** result cache | 6.4 | R1 + measurement gate |

## 8. Open questions (decisions owed before implementation)

- Q1: does the standby replay of delta records (free with D1) become a
  supported read path, or are standby lakehouse reads gated to
  published-only state in v1? (Recommend: published-only; delta reads
  on standbys arrive after primary semantics are stable.)
- Q2: delta storage placement for huge bursts (spill to tablespace?
  compress segments? cap per-table delta size and force publish?).
  Recommend: size cap + forced publish; compression only if measured.
- Q3: interaction with `lakehouse.attach_table` re-attach / identity
  change while unpublished deltas exist (recommend: forbid — same
  two-phase rule as doc 07's PREPARE).
- Q4: does staged mode apply to partitioned managed tables' emission
  (doc 08 partition transforms) in the publisher, or does staged mode
  v1 restrict to unpartitioned? (Recommend: unpartitioned first, keep
  the emission code identical to today's writer.)

## 9. Cross-references

- Doc 00 — goal #4 (writes as fast as local tables): G1/G3 serve it.
- Doc 01 §architecture — writer pipeline: the staged accumulator (doc
  06 §4) becomes the delta source; no new encoding.
- Doc 02 — `lakehouse.write_mode` gains 'staged' alongside doc 14 V3's
  'merge_on_read'; publish lag is a new server/table option.
- Doc 03 §5 — fail-fast: publisher failures surface in the ledger and
  logs, not in DML acks (the one place errors intentionally do NOT
  fail fast is the deferred publish; every other path keeps it).
- Doc 04 — storage layer: ranged reads prerequisite; block cache lives
  behind StorageIo.
- Doc 05 — no type changes; delta stores typed rows.
- Doc 06 §3/§4 — write path: staged mode is a third row in the
  delete-mode matrix (append-deferred); batch accumulator persists.
- Doc 07 §2/§3 — commit protocol amendments (§4.5); MERGE decomposition
  unchanged.
- Doc 08 — optimize: this doc adds the trigger layer + adaptive policy
  to its already-designed analyze/plan/exec.
- Doc 09 — security: rmgr WAL records carry row data (WAL already
  carries row data); cache directory rules (§6.2); no new credential
  surfaces (credentials stay in user mappings, publisher uses the
  attach row's server/user-mapping — the postgres_fdw model).
- Doc 10 — testing additions: crash-point fuzz for the publish window
  (§4.3 table becomes acceptance cases); G5 lag measured in the perf
  gate; cache correctness = byte-identity tests vs direct reads.
- Doc 12 — M4 compaction items point here for the always-on layer;
  M3's MVCC/conflict work is unaffected (D2 keeps remote conflicts out
  of the transaction path).
- Doc 14 — V3 (DV write mode) is the gate for staged DML (§3.5); doc
  14's never-misread principle extends to delta merging (§3.4).
- Doc 13 — perf #3's writer half (flush thresholds, spillable overlay)
  is subsumed by §3/§4; perf #1's GET-count goals are served by 6.3.


## Superseded

2026-12-30 · §6.2 and §6.3a previously used
`lakehouse.cache_max_bytes` (32 MiB to 4 GiB) and a separate
`lakehouse.cache_enabled` switch that bypassed reads and counters
while leaving blocks resident. The owner requested a single size
in explicit kB so that the configured limit also determines whether
the cache runs. The new `lakehouse.cache_max_bytes_kb` permits small
positive budgets and evicts resident blocks at zero. Reset or rollback
can restore capacity but cannot recover evicted blocks. The 256 MiB
default and 4 GiB ceiling stand.

2026-12-26 · §3.4 called mixed copy-on-write and staged writes on one relation
"not a supported shape", and §3.5 said `UPDATE` and `DELETE` on a staged table
commit synchronously "as today". Neither held: nothing refused the mix, and
the commit lost the delete or left the read on the old base (§3.6 lists the
three wrong results). §3.6 makes the D2 row true for published rows.

2026-12-24 · §4.3.1 rule 2 refused a batch that encoded to more than 256 data
files, and a set of small segments that did could not be published at all
without larger files. A batch now ends there and the next one goes on. Until
2026-12-23 a batch held at most 256 segments, so the limit was rarely met.
For this the rows are sent before the digest is computed and the marker armed;
until then both came first.

2026-12-25 · §3.4 set the published base to the last snapshot a publish
committed or found, and to the newest by ancestry only when it committed none;
`publish_table` returned the last one too. A later batch can find its segments
in a snapshot that landed late and is older than the one an earlier batch
committed, and both would have named the older.

2026-12-17 · §4.3.1 listed a crash under asynchronous commit among the ways
a ledger's history is rewound under its identity. The legacy publisher now
flushes the WAL before it sends a batch (module 03), so a crash can no
longer lose a staging commit whose rows the catalog holds.

2026-12-17 · §4.3.1 let a database at extension 1.31 or below (its binary
newer than its installed SQL) publish without the operation marker: no
reconcile, no base check, and a server-log line naming
`ALTER EXTENSION lakehouse UPDATE`. Removed with the collapse of the
pre-release versions to 0.1: no installable version lacks the identity.

2026-12-17 · §3.2 said a promoted standby inherits the delta with "no
operator procedure". The unpublished rows do come back with the WAL. A
promotion or restore that lost the end of the WAL also leaves published
carriers the recovered ledger does not know, so the first publish after it
keeps the publisher off until they are reconciled
([06i](modules/06i-lake-compute-topology.md), "Recovery that can lose an S2
tail"; 04a's cutover rule: "Database restore and failover require a ledger
with all send intents and single-writer fencing").

2026-12-25 · Published legacy rows stayed in the ledger. A library older than
the rule that deletes them (§4.3) takes the absence of published rows as proof
that nothing was published, and answers `count(*)` with the unpublished rows
alone. Load the new library on every server and standby, with a restart, and run
`ALTER EXTENSION lakehouse UPDATE` in every database, before the first publish:
an older extension lets an enrollment with an anchor pass on a table that was
published. Before going back to an older library, publish every staged table and
then call `lakehouse.adopt_base` on it: the marker row that this leaves makes
the older library read the table. For a table that is staged only by the setting
`lakehouse.write_mode`, make the call with that setting on. For a table with a
time-travel pin, clear the pin first and set it again afterwards.

2026-12-23 · A publish batch carried at most 256 segments. A segment is one
commit, so a table with one small commit a second got about 15 snapshots and
files an hour however long it was left to coalesce. The limit only kept the
snapshot's note small; the note is now compact above 256 segments and its size
limits the batch. A library older than this change reads a compact note as
none: after going back to one, a publish whose local flip was lost would be
sent again. Publish and let the flip commit before going back.

2026-12-17 · §4.3.1 rule 1 reconciled a selected segment to any snapshot of
this ledger that listed its id, rule 3 read any listed id as an overlap,
and §4.4 stated "found: flip; not found: emit" by id. A ledger rewound under
its identity issues ids again to other rows, so a segment was flipped
published without being sent. Rule 1 now matches a segment by its content
digest (whole-list digest for snapshots stamped before per-segment
digests), and rule 3 skips the ids rule 1 found foreign
([module 03](modules/03-managed-visibility.md#a-ledger-rewound-under-its-identity-2026-12-17)).

2026-12-17 · §4 listed three publisher wake triggers (bytes or rows, the
age of the oldest segment through `lakehouse.publish_max_lag`, and idle
quiesce), and the P4 row tested lag enforcement through that setting. The
worker implements none of them: it uses the setting only as the sleep
between cycles, as §4's own later text says. Size and age triggers are
proposed separately in spec 17 §4.

2026-12-13 · The fork initialized the block cache only at extension load.
Later assignments could change SHOW while the process kept the first limit.
The shared assignment hook supersedes that behavior after a 32 MiB
two-scan test reproduced the mismatch.

**2026-12-13.** Original §4.2 and P1 inventory superseded because commit batching did not implement file coalescing and the two direct paths sized different representations.

The publisher coalesces across segments into file emissions bounded by
`lakehouse.target_file_size` (doc 08's bin-pack target — SAME knob,
prevention and repair share policy). It writes N coalesced parquet
files, builds ONE manifest + list, and commits ONE snapshot per cycle
(appends during staged mode; DV delete-files in the V3 phase). PUT
volume per DML drops from O(transactions) to O(publish cycles); the
SeaweedFS/S3 intermittently-flaky PUT behavior (observed since M2)
is absorbed by bounded retry inside the publisher, off the transaction
path.

| **size-bounded writer rollover** (`target_file_size`, row-group, compression knobs) | ❌ writer emits one file-set per session, no rollover | G3 coalescing |
| **P1** | `BatchWriter` rolls files at `target_file_size` (GUC-backed), row-group size + compression codec knobs | writer test: N-row push > threshold produces ceil-sized file SET with exact row split; pyiceberg reads the set | R2 |


2026-12-12 (§6.2). Capacity eviction alone kept entries after a remote
handle closed. A new handle must fetch under its own authority, so the old
entries occupied space without serving another read. The last clone now
releases those entries from each participating cache.

The 2026-12-07 legacy publish protocol (§4.3.1, #150) supersedes two
decisions in this document. §4.4's idempotency mechanism — a per-segment
data file whose manifest entry carries the segment id — is replaced by a
snapshot-level marker (`pgdatalake.segment-ids` under a content-derived
operation id) with per-segment reconciliation, because emission coalesces
many segments into size-bounded files, so no manifest entry maps to one
segment. And the §4.3 qualification's lease element — a durable claim
before network I/O whose lease survives the recording transaction — is not
delivered for legacy segments: a SQL function cannot commit mid-call, so no
claim row can be durable before the I/O on the manual path; the catalog's
snapshot log is the durable record. The bound path keeps its lease
(`publication_claims`). §4.3.1 landed in #196.

The 2026-11-26 amendment widened network cache identity to endpoint and
bucket after measuring zero hits across separately opened handles. The
2026-11-27 audit restored handle scope after a loopback provider proved
that fresh clients could read warm bytes despite a provider-side denial.
Earlier throughput receipts using the location cache describe that
revision's behavior. Repeat them on the release candidate.
