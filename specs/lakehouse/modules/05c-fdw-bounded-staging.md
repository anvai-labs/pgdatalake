# FDW direct append: bounded staging (proposed design)

**Status: IMPLEMENTED 2026-12-10** (`fdw_modify.c`'s streamed mode; the
writer's `pg_datalake_write_push_sub`, `pg_datalake_write_discard_from`
and `pg_datalake_write_pending_rows`; qualified by B1–B7 and B9–B11 of
[fdw-direct-write-check.py](../../../src/test/lakehouse/fixtures/fdw-direct-write-check.py)
on the fork build and the stock PG19 package). *(Superseded 2026-12-10:
this page opened as "PROPOSAL — design, not implemented" on 2026-12-09,
the day it was designed, #237; the design text below is kept as written, with the
implementation's departures noted in §7.)*

**Read** [module 05b](05b-fdw-direct-writes.md) (the band this extends),
[module 05](05-iceberg-mutations.md) and [spec 07 §2](../07-transactions.md#2-commit-protocol-managed-write-single-table).
**Own** the FDW band's staging (`fdw_modify.c`'s entry) and three new
exports of the writer's session (`ffi.rs`): a push that carries the row's
subtransaction id, a discard from a subtransaction id, and a pending-row
count. Do not modify the managed TableAM write path or the publisher: they
read their staged rows for the own-writes overlay and the ledger, and
bounded staging there is its own design.

## 1. The problem

`fdw_modify.c` stages every row C-side — `datumCopy` into the entry's
context under `TopTransactionContext`, with the subtransaction id that
staged it — until `XACT_EVENT_PRE_COMMIT`. That is what makes `ROLLBACK`
and `ROLLBACK TO SAVEPOINT` exact (the aborted subtree's rows are pruned by
id) and a transaction whose every insert was rolled back a no-op (no
snapshot, no request). It is also the band's memory cost: the row's width
plus 4 bytes of subtransaction id and 9 bytes per column (an 8-byte `Datum`
slot and a null flag), with the arrays' doubling slack, for the whole
transaction. A ten-million-row `COPY` of ten-column rows at a hundred bytes
each holds about two gigabytes until `COMMIT`. The managed cow path has
the same shape, for the same reason and with the same cost.

After the admission switch, size files by encoded output ([05d](05d-parquet-emission.md)).
Discard a failed owner's provisional descriptors before building the commit.

## 2. Why "push eagerly" is not enough

Once a row is in the writer, `ROLLBACK TO SAVEPOINT` cannot un-push it. A
file that mixed a doomed subtransaction's rows with surviving ones can be
neither committed (the doomed rows would land) nor dropped (the surviving
rows would be lost). 05b's F2 pins exact savepoint pruning; any bounded
design has to keep it, which is the "subtransaction-aware discard" 05b §8
names.

## 3. Design

### 3.1 Two modes per entry

- **Staged** (today's behavior) while the entry's context holds less than
  `lakehouse.direct_stage_max_size` — a new GUC in kB, default 262144
  (256 MB), minimum 0; 0 streams from the first row. It is registered with
  the band's other shared settings, so the stock package has it. The
  entry's context is an `AllocSetContext`; its `mem_allocated` is read after
  each staged row, so the test costs no traversal.
- **Streamed** once the threshold is crossed: every staged row is pushed
  into the writer through the id-carrying push of §3.2 with its recorded
  subtransaction id (so §3.3's discard stays exact for rows staged before
  the switch), the arrays are freed, and every later row goes straight to
  the writer. The switch is one-way for the entry, which lives for its
  transaction. Because released savepoints make the staged id sequence
  non-monotonic (top level 1, a savepoint 2, released, top level 1 again),
  the flush-at-id-change rule fragments at the switch itself: the rows
  staged before it keep separate owner runs. Each nonempty run can
  produce several files.

**2026-12-13 amendment.** The staging threshold governs tuple memory.
[05d](05d-parquet-emission.md) controls physical file boundaries on
both paths. F2 and B6 fit in one file because those particular inputs
stay below the encoded rollover and column-chunk limits. For example,
with two columns and one row per group, 16,385 rows need two files
even when their bytes fit well below the target. The 32,768-chunk cap
closes the first file after 16,384 groups.

### 3.2 The writer never mixes subtransactions in a file

`pg_datalake_write_push_sub(ws, row_json, subid)` pushes one row tagged with
the subtransaction id that staged it. The session records the id of the
rows in its buffer; when a row's id differs, the buffer is flushed first (a
file tagged with the buffer's id) and the buffer continues under the new
id. **2026-12-13.** [05d](05d-parquet-emission.md) governs file cuts on both
paths. An owner can have several files. B9 checks equal geometry on identical
rows through both paths with no intervening savepoint. The staging threshold
only controls admission. This supersedes the old B9 sizing assertions and
stock exception in §§3.6, 4 and 7.

### 3.3 Discard on subtransaction abort

`pg_datalake_write_discard_from(ws, from_subid)` removes every flushed
entry whose id is `>= from_subid` — their objects stay under the table
location as orphans, never referenced by a snapshot, the rule 05b §2
already states — and resets the buffer if its id is `>= from_subid`; it
returns the number of rows discarded.

The band's existing subtransaction-abort callback (registered for the
staged pruning) calls it in streamed mode with `mySubid`; in staged mode it
prunes the arrays as today. The whole-transaction `ROLLBACK` needs no
discard: the abort callback frees the session, as now.

Three facts of core make the rule sufficient. The top-level transaction's
rows carry subtransaction id 1 (`TopSubTransactionId`); nested savepoints
are numbered upward from 2 for the life of the transaction; and a rollback
to an outer savepoint aborts the inner subtransactions from the innermost
out, each with its own callback and its own id, so `RELEASE SAVEPOINT`
needs no action — a released subtransaction's files keep their id and are
taken by the next enclosing abort's `>=`, or committed with the rest.

### 3.4 Commit and the zero-survivor case

`pg_datalake_write_pending_rows(ws)` returns the rows in the flushed files
plus the buffer. In streamed mode the commit loop commits only when it is
above zero — the writer refuses an empty commit ("no data files in
snapshot"), and a transaction whose streamed rows were all rolled back must
leave no snapshot and make no request, as a staged one does. The
`PRE_PREPARE` refusal consults the same count. Staged mode keeps its
`nrows == 0` test and, at `PRE_COMMIT`, pushes through the plain
`pg_datalake_write_push` (no id, no per-id flush): its surviving rows are
final by then, and a one-file snapshot must not depend on how many
savepoints the transaction used.

### 3.5 What does not change

The commit's requirements and retry bound, the error mapping, the release
of the session on cancel and abort, the batch size, the type check at the
open, the first-write commit order, the identity rules — all of 05b §2
and §7. External tables have no read-your-writes, streamed or not.

### 3.6 Costs

- In streamed mode a subtransaction that stages rows gets its own file or
  files, in ONE snapshot: a transaction with many savepoints above the
  threshold produces many, possibly tiny, files — the fragmentation caveat
  of [spec 18 §3b](../18-anvai-lake-dml.md#3b-operations-fragmentation-and-maintenance-explicit-caveat),
  scoped to transactions that large. The threshold keeps every smaller
  transaction on the buffered path.
- Measure staged rows, encoder and upload separately. A discard leaves
  uploaded objects unreferenced. Cleanup requires the [retention](retention.md) gate.

## 4. Qualification tests (all required before this lands)

| # | Case | Asserts |
|---|---|---|
| B1 | `COPY` of 200000 rows with `lakehouse.direct_stage_max_size = '1MB'`, then inside the same transaction `pg_backend_memory_contexts` | the entry's context stays under the threshold plus slack (the rows are in the writer); `COMMIT` → one snapshot, the committed file read with pyarrow holds every row, the read-back is exact |
| B2 | streamed rows, `ROLLBACK` | no snapshot; the uploaded objects exist and none is referenced |
| B3 | streamed rows, `ROLLBACK TO` a savepoint taken after a first `COPY`, a second `COPY` inside it, a third after the rollback | the committed snapshot holds the first and third `COPY` only; the files its manifests reference are exactly the surviving ones; the savepoint's files were uploaded and are unreferenced |
| B4 | a released savepoint | `SAVEPOINT a; COPY; RELEASE a; SAVEPOINT b; COPY; ROLLBACK TO b` keeps a's rows and drops b's; a rollback to a savepoint taken before a drops a's rows too |
| B5 | every streamed row rolled back | the pending count is zero: no snapshot, no commit request |
| B6 | below the threshold | today's F2 byte for byte — one file across a savepoint boundary — and the staged path was taken |
| B7 | Owner boundaries | With each surviving run inside both the encoded target and the column-chunk cap, this fixture yields one file per run. Larger runs may produce multiple files. |
| B8 | mutation checks | Removing discard or per-id cuts breaks B3–B5. Tagging finalized rows breaks B6. Restoring JSON sizing breaks B9. |
| B9 | identical encoded rollover | 100000 compressible one-kilobyte rows at 32 MiB produce one file of identical length on both sides of the admission switch. |
| B17 | a discard that fails after a failed switch | the rollback retries it for every owner: the surviving rows commit once, also when the first retry fails and an enclosing rollback follows. [fdw-discard-retry-check.py](../../../src/test/lakehouse/fixtures/fdw-discard-retry-check.py) injects the failure in a relinked copy of the module. |

The fixture is [fdw-direct-write-check.py](../../../src/test/lakehouse/fixtures/fdw-direct-write-check.py)'s
commit-capturing origin with pyarrow as the independent row oracle; B3 and
B7 read the committed snapshot's manifest list to tell referenced files
from orphans.

## 5. Out of scope

The managed cow path and the publisher (their staged rows feed the
own-writes overlay and the ledger capture); read-your-writes for external
tables; any change to what a `COMMIT` asserts or to the commit bound.

## 6. Supersession record

*Executed 2026-12-10 (#239):* 05b §8's last bullet is struck with its landed
note, B1–B7 and B9–B11 (B8 is the mutation list, recorded in #239's body)
sit in module 05's boundary-contract table next to F1–F11 with F2's
parenthetical amended by a dated note, and spec 07 §2's commit protocol
names the GUC.

## 7. Where the implementation departs from the design

1. **The staging threshold is read off the rows' own context.** The staged
   rows and their copies live in a child of the entry's context
   ("lakehouse FDW rows"); its `mem_allocated` is the measure, and the
   switch frees the rows by deleting that context in one step. The
   entry's own context ("lakehouse FDW write") keeps the descriptor, the
   identity and the bookkeeping — B1 observes 512 kB of it after a
   200000-row `COPY` (the row strings rendered at the switch are palloc'd
   there and freed; an allocset keeps its blocks).
2. The admission limit ranges from 0 to 1 GiB. Both packages also
   register file, group and codec settings. Run B9 on both.
3. **A discard failure is reported, not raised.** The subtransaction-abort
   callback may not raise an ERROR; a failure (a buffer that cannot be
   re-created, or a panic below the discard) is logged as a WARNING and
   left to the commit. The buffer can still hold the aborted rows, so from
   then on the session refuses every push and flush, and the commit fails.
   A later discard of the same owner that succeeds clears the refusal.
   A failed switch (item 5) returns the entry to staged mode, so the abort
   callback retries the discard for staged entries as well.
   *(2026-12-22: before this the refusal was missing, and the commit could
   have published the aborted rows.)*
4. **A streamed entry's commit count is the writer's pending rows**, and
   the `PRE_PREPARE` refusal consults the same count; a staged entry keeps
   its `nrows`.
5. **The switch is all or nothing.** A push in the switch loop can fail
   catchably — the shared codec refuses a NaN float or an infinite date
   when the row is rendered, an upload can fail, a cancel can land — and a
   statement that recovers from that failure (an `EXCEPTION` block,
   `ROLLBACK TO SAVEPOINT`) must find the entry exactly as it was. So the
   failure path drops whatever the switch pushed (the session was empty
   before it; uploaded files become orphans), returns the entry to staged
   mode, and re-raises: the abort callback prunes the arrays by
   subtransaction id as before, and `PRE_COMMIT` pushes the survivors
   through the plain push — a NaN refused in the switch is refused again
   there, loudly, as it always was; an outer row the codec refuses is
   refused at `COMMIT`, never dropped from a committed transaction. The
   first implementation set the streamed flag after the loop, so a caught
   failure left the entry half-switched (rolled-back rows committed,
   surviving rows twice — the first review's blocker); the second set it
   before the loop without the reset, which would have silently lost the
   outer rows a first-push failure left unpushed. B10 pins the first
   failure's two shapes, B11 the second's (an outer NaN row rendered for
   the first time by the switch an inner statement triggers).

## Superseded

### 2026-12-13 · File-count assumptions

The former wording omitted independent rollover and column-chunk cuts.
The historical continuation of §3.1 and B7 read as follows.

  staged before it become one file per id run, in the snapshot's file set.

Ordinary transactions — the threshold is a quarter of a gigabyte — never
leave the staged mode, so F2's contract and its one file per snapshot stay
byte for byte.

| B7 | the per-subtransaction file | in streamed mode, with each run below the file target, the committed snapshot's data-file count equals the number of subtransaction runs that staged surviving rows |

**2026-12-13.** JSON length diverges from physical bytes with dictionaries and compression.

id. In streamed mode the rollover is by MEASURED bytes, not the estimate
the plain push uses: the session sums the buffered rows' JSON lengths and,
before accepting a row that would carry the sum past
`lakehouse.target_file_size`, flushes the buffer first (an empty buffer
always takes the row). The estimate
(`num_rows * last_avg_row_bytes`, seeded at 64 bytes per row and corrected
only after the first flush — 05b §7 item 10) would let a fresh streamed
session buffer `target / 64` rows whatever their width: two million 1 KB
rows, two gigabytes, in the first file. The staged mode keeps the plain
push and its estimate, so F3's rollover pin is unchanged. A streamed
file's JSON bytes are therefore at most the target, except for a single row
larger than the target, which has a file of its own. Its Parquet encoding
is of the same order, not smaller: the writer does not compress by default,
and a long incompressible text cell costs a four-byte length prefix in
Parquet against three bytes of JSON punctuation, so a file of such cells
exceeds the target by a few bytes per cell — the bound holds to within a
small constant. Every flushed entry carries its subtransaction id beside
its path.

**2026-12-13.** The original cost and acceptance assumptions below
used a file target as a memory budget. Group and upload limits now
control the writer independently on both packages.

The writer could bound it. Its buffer rolls files at
`lakehouse.target_file_size` — in streamed mode by measured bytes (§3.2) —
and uploaded files are orphans until the commit references them (05b §2).
What the writer cannot do today is take a row back.

  transaction on the one-file path.
- Memory in streamed mode is bounded by `lakehouse.target_file_size`
  (128 MB by default), as a worst-case multiple rather than exactly: the
  buffer holds rows whose JSON bytes sum to the target, the Arrow builders
  those rows are decoded into are of the same order, and a flush encodes
  the whole file into memory before the upload, so the peak at a flush is
  about two to three times the target — independent of the row count,
  which is the property the band lacks today. The entry's context holds
  bookkeeping only.
- A discard orphans the uploaded objects; the orphan rule of spec 07 §2
  collects them.

| B8 | mutation checks | discard disabled → B3, B4, B5 fail; the per-id flush disabled → B3 fails (surviving rows lost with the buffer, or doomed rows committed); the staged-mode `PRE_COMMIT` push switched to the id-carrying push → B6 fails (two files); the measured rollover replaced by the estimate → B9 fails |
| B9 | streamed rollover is by measured bytes | 300000 one-kilobyte rows with `lakehouse.target_file_size = 32768` and the staging threshold at its minimum → every committed file's JSON bytes are at most the target (about ten files), not one file of `target / 64` rows — the estimate's lag (05b §7 item 10) does not govern streamed mode |

2. **The GUC is `lakehouse.direct_stage_max_size`, 0 to 1 GB in kB.** It is
   registered with the band's other shared settings, so the stock package
   has it; the stock package has no `lakehouse.target_file_size`, so B9's
   case is skipped there.

## 2026-12-13 · Failure across a savepoint

[05d failure boundaries](05d-parquet-emission.md#failure-boundaries--2026-12-13)
govern owner changes during streaming. A failed parent flush remains
pending through child rollback. See B12 in the direct-write fixture.

A successful rollback that removes all buffered or streamed rows releases
the native writer. The next row resolves the surviving relation options.
B16 checks an aborted codec and group-size change in both modes. Retain
the session if a parent still owns rows or discard failed.

### Savepoint ownership · 2026-12-13

The subtransaction that first enrolls a relation owns its cached write
entry. On abort discard entries created anywhere in that subtree, including
released children. The next statement resolves the destination, mapping,
descriptor, mode and policy together. Keep parent entries and apply normal
row and file rollback to them. Managed staged and COW entries follow the
same ownership rule. B16 changes the destination and writer options before
an inner savepoint, releases the inner savepoint, then rolls back the outer
one. Only the restored destination may receive a commit.
