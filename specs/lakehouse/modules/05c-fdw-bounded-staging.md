# FDW direct append: bounded staging (proposed design)

**Status: PROPOSAL — design, not implemented.** Until it lands, module 05b's
contract holds as written: a direct append holds its rows in the
transaction's memory until pre-commit, and a large `COPY` costs memory in
proportion to its rows. Nothing here changes a released behavior.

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

The writer could bound it. Its buffer rolls files at
`lakehouse.target_file_size` — in streamed mode by measured bytes (§3.2) —
and uploaded files are orphans until the commit references them (05b §2).
What the writer cannot do today is take a row back.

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
  staged before it become one file per id run, in the snapshot's file set.

Ordinary transactions — the threshold is a quarter of a gigabyte — never
leave the staged mode, so F2's contract and its one file per snapshot stay
byte for byte.

### 3.2 The writer never mixes subtransactions in a file

`pg_datalake_write_push_sub(ws, row_json, subid)` pushes one row tagged with
the subtransaction id that staged it. The session records the id of the
rows in its buffer; when a row's id differs, the buffer is flushed first (a
file tagged with the buffer's id) and the buffer continues under the new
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

## 4. Qualification tests (all required before this lands)

| # | Case | Asserts |
|---|---|---|
| B1 | `COPY` of 200000 rows with `lakehouse.direct_stage_max_size = '1MB'`, then inside the same transaction `pg_backend_memory_contexts` | the entry's context stays under the threshold plus slack (the rows are in the writer); `COMMIT` → one snapshot, the committed file read with pyarrow holds every row, the read-back is exact |
| B2 | streamed rows, `ROLLBACK` | no snapshot; the uploaded objects exist and none is referenced |
| B3 | streamed rows, `ROLLBACK TO` a savepoint taken after a first `COPY`, a second `COPY` inside it, a third after the rollback | the committed snapshot holds the first and third `COPY` only; the files its manifests reference are exactly the surviving ones; the savepoint's files were uploaded and are unreferenced |
| B4 | a released savepoint | `SAVEPOINT a; COPY; RELEASE a; SAVEPOINT b; COPY; ROLLBACK TO b` keeps a's rows and drops b's; a rollback to a savepoint taken before a drops a's rows too |
| B5 | every streamed row rolled back | the pending count is zero: no snapshot, no commit request |
| B6 | below the threshold | today's F2 byte for byte — one file across a savepoint boundary — and the staged path was taken |
| B7 | the per-subtransaction file | in streamed mode, with each run below the file target, the committed snapshot's data-file count equals the number of subtransaction runs that staged surviving rows |
| B8 | mutation checks | discard disabled → B3, B4, B5 fail; the per-id flush disabled → B3 fails (surviving rows lost with the buffer, or doomed rows committed); the staged-mode `PRE_COMMIT` push switched to the id-carrying push → B6 fails (two files); the measured rollover replaced by the estimate → B9 fails |
| B9 | streamed rollover is by measured bytes | 300000 one-kilobyte rows with `lakehouse.target_file_size = 32768` and the staging threshold at its minimum → every committed file's JSON bytes are at most the target (about ten files), not one file of `target / 64` rows — the estimate's lag (05b §7 item 10) does not govern streamed mode |

The fixture is [fdw-direct-write-check.py](../../../src/test/lakehouse/fixtures/fdw-direct-write-check.py)'s
commit-capturing origin with pyarrow as the independent row oracle; B3 and
B7 read the committed snapshot's manifest list to tell referenced files
from orphans.

## 5. Out of scope

The managed cow path and the publisher (their staged rows feed the
own-writes overlay and the ledger capture); read-your-writes for external
tables; any change to what a `COMMIT` asserts or to the commit bound.

## 6. Supersession record

When this lands: strike 05b §8's last bullet with a dated landed note, move
B1–B9 into module 05's boundary-contract table next to F1–F11, amend that
table's F2 row — its parenthetical "rows are staged C-side: an aborted
transaction uploads nothing" is true below the threshold only, and B2
asserts uploaded orphans after a streamed abort — with a dated note, and
add the GUC to spec 07 §2's note on the commit protocol. Until then 05b's
text is the contract.
