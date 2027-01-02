# Anvai Lake managed visibility and local ledger

The [write handle and receipt contract](03a-client-receipts.md) specifies membership across batches, client-visible failures, rollback, multi-table reads and the failover durability gate.

**Read** [shared contracts](00-integration-contracts.md) and [DML rules](../18-anvai-lake-dml.md#5-read-rules-mvcc-and-conflict-handling). **Own** the PostgreSQL snapshot/command rules, TableAM staged capture and overlay in `tableam.c`, and `managed_count.c`. Own local ledger schema and migrations through the shared SQL integration change. The publisher owns transitioning a publication claim. Catalog and reader supply immutable pinned results and operation membership.

The [staged capture enrollment contract](03b-managed-capture-binding.md)
defines the handoff from an approved local generation to the publisher's
durable claim. Its executable red exercises ordinary INSERT and the 1.6
ledger before the enrollment provider is wired.

[Capture-bound row security](03c-managed-rls.md) specifies the fork's
opt-in serial scan and heap parity requirements. Protected reads count
the rows that pass PostgreSQL security qualifications.

## Implementation

1. Capture supported staged INSERTs and their stable operation/segment IDs with their PostgreSQL transaction. Include an immutable table binding or verifiable durable reference, payload version and logical row count. Preserve savepoint semantics and relation lifecycle. Use normal PostgreSQL visibility for committed entries and a command-aware overlay for own earlier commands.
2. Pair a PostgreSQL snapshot with a compatible published pin. Apply only PG-visible operations absent from that pin. Derive membership from the publication evidence, including after a lost catalog reply. Preserve pending rows for older supported pins. An unknown proof or a future operation requires a compatible retained pin or an explicit consistency error. Never treat a remote failure as an empty base.
3. Expose one local adapter to claim and finalize exact segments. The ledger schema owns uniqueness, segment/payload integrity, claim lifetime, lease generation checks and retention. Group readers and reclaim data by certified retention/cut validity. A relid drop or rebound must not redirect prior work to a new remote UUID.
4. Derive metadata COUNT from the same published pin and local overlay proof, with PostgreSQL permissions, view behavior and RLS intact. Fall back to an ordinary scan when proof fails. Keep a single owner for scan-time visibility and COUNT. First delivery is append only.

### Statement and transaction storage (2026-12-29)

The host checks certified additions with one seen-ID set and keeps one
immutable array of members. Each known pin borrows its prefix until
selection returns. A known empty prefix at enrollment uses a NULL
pointer and a zero count, including for the parent of a pending v2
publication. The membership state distinguishes it from an unknown pin.
A proved pending head owns independent storage. The
selector walks newest first, removing suffixes only for shared prefixes.
It checks arbitrary complete claims in full, including those after the
chosen pin. A cut requires zero invisible members and zero uncovered
visible segments with missing payloads. The overlay is emitted in
ascending order once. COUNT merges it with ordered visible counts and
refuses unmatched IDs and overflow. A bound reader verifies the ordered
segment IDs and sealed payload digests before decoding each payload.

The transaction owns geometrically grown slot arrays and reserves the
remaining COPY batch on demand. Each contiguous run of rows with one
subtransaction owner holds copies in a child memory context. A parent
that writes again after RELEASE starts another run. Subtransaction abort
pops the affected suffix, restores row count and frees its copied values.
The retained arrays keep their capacity for reuse. Command visibility and
layout checks still apply on every insert.

Identity and published base use a relation-OID scan key on the
attachment primary key. The private snapshot and identity lookup's
command ID remain those of the requesting scan. A missing index allows a
keyed heap scan. No mapping or authorization decision is cached.

A serial staged scan uses one ordered read-only cursor under the pushed
snapshot. Fetch at most 32 ledger tuples per call. Parallel readers keep
their bounded claims. The table AM gives the decoder the exact bytea
length and reuses one schema per scan. The JSON visitor validates the
entire document and builds projected Arrow batches.
A serial scan completes the overlay before it can return the first staged
row, including under LIMIT. A parallel reader validates its whole claim.
The host catches errors inside the spill or interrupt callback, stops decoding and
rethrows the original error after the Rust frame returns.

### Projected staged batches (2026-12-29)

[Anvai Lake I/O](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/staged.rs)
takes authorized segments, schema, projection and a retention budget.
The reader and publisher share typed JSON checks and positional padding.
The Arrow reader reuses one vector of cell slots within a segment and
borrows unescaped strings from the input until the builder copies the
selected values. Escaped text and tagged objects still use JSON storage.
Omitted binary values pass the same hex checks without allocating the
decoded byte buffer. Publication retains its owned JSON rows. No scratch
reference can outlive the segment. This saves work after the ledger read.
Validation still consumes the entire payload even under LIMIT. The
[shared-reader comparison](../../../scripts/perf/staged_readers_20261229/README.md)
measures the local PostgreSQL consumer.
The reader validates every cell, including omitted fields and interior
NULs, and builds typed Arrow record batches in schema order. Missing
trailing values are null. Each field preserves its logical Iceberg type
and any supplied field ID. Integers and floats keep wire precision.
Date days and time microseconds use signed 64-bit values. Decimal and
UUID spellings retain their original UTF-8 until type input. Binary and
microsecond timestamp values remain typed. The reader and publisher use
the same strict binary decoder. After the hex prefix each byte requires
two ASCII hex digits. A sign is invalid even on an omitted column.

The [PostgreSQL adapter](../../../src/backend/access/lakehouse/staged_store.c)
includes residual inputs in the projection. Whole-row and bound reads
capture all live columns because a bound scan can narrow the map later.
The adapter uses the published reader's batch mapping and Datum conversion.
PostgreSQL input functions, narrowing checks and typmods apply at delivery.
For over-width UTF-8 spans the shared [batch adapter](../../../src/backend/access/lakehouse/batch_fill.c)
uses the type input function for staged values. It accepts excess spaces
for varchar and char, rejects other excess characters and clips name at
a complete character boundary. Published values must still fit the
pinned descriptor. The [managed projection guard](../../../src/test/lakehouse/fixtures/managed-projection-check.py)
checks that an over-width published name raises 42622 even when omitted.
The adapter resets this policy when mapping each batch.
Borrowed views expire on advance, clear or close.

A batch ends at a segment boundary, 1,024 rows or after the row that
brings estimated values to 64 KiB. The scan retains an ordered prefix
under its byte limit. With a tracked budget the shared reader requests
[credit as batches fill](21a-instance-ranges.md#memory-budget--2026-12-15)
and replays retained batches from their Arrow buffers. PostgreSQL supplies
the ceiling and a rewindable spill destination. Once a batch does not
fit, the adapter writes it
and the whole suffix as Arrow IPC batches to a rewindable, zero-budget
PostgreSQL tuplestore. Rescans replay the prefix and spill in order.
Parallel readers discard both before refilling a claim. ANALYZE uses
the decoded row count. The [standalone tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/tests/staged_arrow.rs)
exercise the Arrow API with host integration disabled. PostgreSQL is the
only integrated consumer of this overlay.

Each scan process requests the [tracked retention budget](21a-instance-ranges.md#memory-budget--2026-12-15)
when enabled. A refused growth request can still yield a smaller grant.
If the next complete batch cannot be funded, the stored prefix stays
in memory and the rest spills. Only a failure to retain the first batch
makes the entire scan spill. PostgreSQL enforces `temp_file_limit`. The budget accounts for retained Arrow arrays and batch
slots. Schema, SPI pages, detoasting, decode and delivery scratch, the
largest row, IPC buffers, tuple storage overhead, allocator overhead and
transaction-owned writes can require additional memory.

## Independent test package

### First red case for managed COUNT

Reproduced on the local assertion-enabled fork used for PR #47 with extension 1.6. On an attached, initially empty table `events(id bigint)` using `write_mode='staged'`, issue the following as one backend. Both input IDs are non-NULL. The ordinary scan is the row oracle.

```sql
INSERT INTO events VALUES (10);
PREPARE n AS SELECT count(*) FROM events;
BEGIN;
INSERT INTO events VALUES (20);
SELECT array_agg(id ORDER BY id), count(id) FROM events;
EXECUTE n;
ROLLBACK;
EXECUTE n;
```

The scan observed `[10,20]` and `count(id) = 2`. The optimized COUNT returned **1** inside the transaction and **1** after rollback. Required results are **2** then **1**. The ledger sum is available for the committed row. The new row is still in backend-local staged capture until pre-commit. Recomputing the ledger sum at execution cannot see it. [Managed COUNT](../../../src/backend/access/lakehouse/managed_count.c) · [TableAM capture](../../../src/backend/access/lakehouse/tableam.c)

The executor now falls back to the ordinary aggregate while this backend has write state for the relation. A read uses the same non-creating lookup as the TableAM scan. The generic-plan regression exercises seven committed rows and two new rows, a rollback to one new row, full rollback, another insert and commit. Expected counts are 9, 8, 7, 8 and 8. [Regression SQL](../../../src/test/regress/lakehouse/sql/count_elision.sql)

An FDW successor can share a proof for the published pin. The managed caller must also account for this backend's writes and for the PostgreSQL-visible segments already included in the selected pin.

### The ledger is the table only for a delta-only scan

**Rule (binding).** `lakehouse.managed_count` may answer from the ledger only
where a scan of the same relation reads nothing but the unpublished delta. The
rule is the scan's own (`lakehouse_scan_common_setup` and
`install_staged_read` in `tableam.c`), and it is decided at execution, where
the write-state, RLS and inheritance gates already are:

- the relation resolves to the staged write mode (`lakehouse_rel_write_mode`:
  the `write_mode` reloption, else since extension 0.13 the table's row of
  `lakehouse.managed_tables`, else the session GUC). A cow table keeps every
  row in the remote table. A table switched from staged to cow keeps its
  ledger rows, and neither a scan nor the count reads them;
- the relation has exactly one attach row, and it carries no time-travel pin
  (`lakehouse.managed_tables.snapshot_id` — the only pin a managed scan
  honors; a pinned scan serves exactly that snapshot and no delta). Without
  the attach row the scan refuses (`0A000`), and so does the count;
- the attach row names no published base and no segment is published (what is
  published is read from the remote table; a publish deletes its segments,
  spec 15 §4.3), and no unpublished segment has a NULL `row_count`.

Every other `count(*)` runs the ordinary aggregate through the same scan and
answers what the scan answers. Counting a cow table from the manifests, as
the FDW does, is not done here; it is a follow-up that needs its own proof.

Two more ways a rewritten count could leave its scan (2026-12-06):

- `FROM ONLY parent` is never rewritten. `managed_count()`'s fallback counts
  the relation by name, children included, so it cannot carry the `ONLY`: a
  staged parent with eight rows and an attached managed child with two
  answered 10 for `count(*) FROM ONLY parent`, where `count(id)` answered 8.
  The planner hook now declines every relation with children, plain counts
  included, as the executor's gate already did; the planner's own aggregate
  answers them, children included or excluded as the statement says. That
  comes before the rewrite chooses the cut's count for a capture-bound
  relation, so a bound parent with children answers `count(*)` as its scan
  does, with the refusal (`0A000`, "bound managed capture does not support
  inheritance scans"), and not with a count of the parent alone. This last
  sentence is read from the code, not probed with the binding fixture.
- The ledger and the fallback are read under the statement's active
  snapshot, the one its scan reads under. A `count(*)` cursor had read the
  ledger under a fresh snapshot at FETCH: with another session committing
  two staged rows between the DECLARE and the FETCH, the count cursor
  answered 10 while a scan cursor declared beside it answered 8. Both answer
  8 now.


**The rewrite's function lookup costs the caller nothing (2026-12-07).** The
planner hook resolves `lakehouse.managed_count(oid)` and
`managed_count_cut(regclass)` from the catalog by name, argument type and
the extension's schema — not through the parser's name resolution, which
checks `USAGE` on the schema as the *current* role. The extension creates
schema `lakehouse` without a `GRANT`, so a grantee with `SELECT` on a
managed table and nothing on that schema was refused for the extension's
schema (`permission denied for schema lakehouse`) before the table's own
privilege was consulted; on a capture-bound table the swallowed lookup fell
back to the ordinary aggregate over the bound scan — the file read the cut
count exists to avoid, and the bound gate's `0A000` wherever that scan is
refused. `count(*)` now costs such a grantee exactly what it costs on a heap
table: `SELECT` on the table, re-checked inside the function as the caller,
and RLS. The resolution is cached per backend and re-resolved on `pg_proc`
invalidation, so `CREATE EXTENSION` / `ALTER EXTENSION UPDATE` in the same
backend are observed; below 1.20 the cut function stays unresolved and the
bound gate's refusal stands. The functions keep the default `EXECUTE` grant
to `PUBLIC`: an administrator who revokes it refuses the rewrite to those
roles at execution, as for any function a plan runs. Pinned by regress
`managed_count_grantee` (the grantee's count is the first resolution in its
backend; a role without `SELECT` is refused for the table) and by the cut
fixture's reader without schema `USAGE` (`managed_count_cut` in the plan,
one observation GET).
**Second red case (2026-12-05).** An attached managed table over a 200-row
Iceberg table, `CREATE TABLE ... USING lakehouse WITH (write_mode='cow')`, no
ledger rows: `SELECT count(*)` answered **0** from the empty ledger with no
request at all (the plan is a bare `Result`), while `count(id)`, `sum(id)`
and `count(*) ... WHERE id > 0` read the table and answered 200, 20100 and
200. A foreign table over the same Iceberg table answered 200 from the
manifests. The same table pinned to snapshot 1 answered 0 while `count(id)`
answered 200. A staged table with unpublished rows also answered the
ledger's rows under a pin, where its scan serves the pinned snapshot and no
delta, and under the default cow GUC, where its scan reads the remote table
(offline, the scan failed against the dead endpoint and the count answered
8). Every managed table under the default `write_mode='cow'` was affected.

Verified by the reader-reuse smoke (`reader-reuse-smoke.py`): `count(*)`
returns the row count on both faces, at the head of the one-file, the
twelve-file and a two-snapshot table and at a pin of the last, with the wire
record reconciled with the product ledgers. The managed count costs the
ordinary aggregate's requests: 10 for the one-file table and 66 for the
twelve-file table, against 5 and 6 for the FDW's manifest count.
[Regression SQL](../../../src/test/regress/lakehouse/sql/count_elision.sql)
pins the refusals offline against a dead endpoint, creating no catalog
object: a cow reloption, the cow GUC on a table without one, a pin and a
published base each fail `count(*)` with the scan's `08000`, and the ledger
count returns for the staged-only table once the pin is removed. A cached
plan follows the GUC and the pin as they are when it runs (prepared under
the staged GUC, it answers the scan's `08000` after the GUC or a pin
changes, and the ledger count again once restored), and a table whose attach
row was deleted refuses with its scan's `0A000` instead of the ledger's rows.

### Column layout of staged rows

**Rule (binding, 2026-12-07).** A managed table's rows are positional under
the column list the table had when they were written: its legacy ledger
segments carry every non-dropped column of the time, and the schema of its
files in the catalog is fixed when the remote table is created or attached
(every scan projects it by name, every publish compares against it). The
layout is therefore fixed once the table has an identity (an attach row or
a `table=` option) or any legacy segment, and every change is judged
against that:

- **A segment is never skipped.** One that does not decode fails the scan
  (`55000`, with the decoder's reason and the segment id), as the bound-capture
  overlay reader already fails on a payload it cannot decode. Skipping it —
  the behavior before this rule — hid the rows from every scan while `count(*)`
  kept answering `row_count` from the ledger.
- **ADD COLUMN and RENAME COLUMN are refused** (`0A000`) once the layout is
  fixed. The files would lack an added column — every scan and the next
  publish would fail (probed: `column "extra" not in parquet schema`, then
  `could not open write session: ... column extra is not in table
  events's schema`). Both halves hold for a column added locally only,
  which the remote schema does not know. *(Amended 2026-12-09, #224:)*
  when the remote schema itself has grown by an optional column, a file
  that predates the column reads NULL for it on the unscoped path
  ([spec 05 §4](../05-types.md#4-schema-evolution-iceberg-rules-adopted-verbatim)),
  and a second local table carrying the column reads the grown table
  (fixture `schema-evolution-read-check.py`); the refusal stands on its
  other grounds — staged rows are positional under the column list, the
  rename hazards below, and a publish whose column the remote schema
  lacks. They carry a column under its old name — a rename
  breaks every scan of a published table, strands staged rows at publish,
  and renaming another column onto a dropped column's name would serve the
  dropped values (all three probed; the states of the last, for a file
  that carries the name, are traced in spec 05 §4 — while the remote
  schema still lists the dropped column, as a local `DROP COLUMN` leaves
  it, the file's field carries that column's ID and name and the dropped
  values are served; only once the remote schema carries the name under a
  new column's own field ID — a re-add, or a published rename — does the
  column read NULL or the scan get refused; a name the remote schema has
  dropped without relisting is still served by name alone, 2026-12-09).
  The refusal is applied to the relation the
  statement names and, when the statement recurses, to its inheritance
  children and partitions, because core applies the change to them as
  well, and to the columns of a materialized view. A child that already
  has an added column is core's merge (a NOTICE), not a refusal. A table
  without an identity may still add, drop and rename columns; `ADD COLUMN
  IF NOT EXISTS` on a column the table has, `DROP COLUMN IF EXISTS` and
  `ALTER TABLE IF EXISTS` on what is missing stay core's NOTICE, renaming a
  column the table does not have stays core's own error, and setting the
  access method a table already uses stays core's no-op. The hook takes no
  lock into core's own lock request and tolerates a relation dropped while
  it looks (no relation, nothing to check; 800 concurrent `ALTER TABLE`s
  against 400 `DROP`/`CREATE` cycles of the same heap table: no error).
  `managed_ddl.c`'s ProcessUtility hook carries the
  refusals, for the relation's owner only, in databases without the
  extension it matches no relation (an access-method OID of 0 is also that
  of views, sequences, foreign and partitioned tables), and it leaves a
  capture-bound table to the
  certified publication path, whose contract on a changed source shape is a
  fresh enrollment (`managed-capture-binding-check.py`: after an
  `ADD COLUMN` an INSERT under the new shape is refused `55000` and nothing
  is captured, and so is a read, `55000` `managed capture source schema
  changed`, until the fresh enrollment) — no file under a changed
  shape is published, or read, on the bound path without that approval.
- **Segments written under an older layout read padded.** A row that
  predates an appended column is a prefix of the column list, so the decoder
  supplies NULL for missing cells. Both the Arrow reader and the publisher's
  `parse_row_json_padded` use the same `padded` iterator. A row
  hidden before this rule reappears and still reads NULL once published. The
  own-transaction read pads the same way, as a guard: no DDL reaches that
  state now (a legacy table cannot be written without an identity, and
  with one ADD COLUMN is refused; a capture-bound table's read under a
  changed layout is refused by that path's own check,
  `managed capture source schema changed`). *(Pinned 2026-12-09, spec 22
  §2.2.)* Regress `managed_ddl` reads a hand-written short segment;
  fixture `layout-pad-publish-check.py` publishes one — a two-cell row on
  a three-column staged table becomes a file whose third column is NULL,
  and the table reads `8 | eight | NULL` from it — and with the publish
  pad removed the publish refuses the row (`row has 2 cells, schema has 3
  columns`). The own-transaction pad in `tableam.c` (a row staged before
  an appended column reads NULL from `entry->natts` on) stays a guard
  without a test of its own: no statement reaches it, since each of its
  premises is refused and pinned — a legacy table without an identity
  cannot be written, `ADD COLUMN` is refused once it has one, and a
  capture-bound read under a changed source layout is refused as above.
- **DROP COLUMN is refused ahead of the DDL** (`0A000`, hint
  `lakehouse.publish_staged`) while the table has unpublished legacy segments
  or rows staged in the transaction: a row carrying the dropped column has
  one cell too many, and a middle column would shift every cell after it.
  Once the rows are published the reader ignores the column the files still
  carry, later inserts publish with it NULL, and the column can go (probed
  end to end). It goes from this table only. A NOTICE says so, in a session
  that has loaded the library, because
  [changes need every column](#changes-need-every-column) of the lake table.
  `DROP COLUMN IF EXISTS` on a column the table does not have
  is core's NOTICE. The hook descends to inheritance children and
  partitions only when the statement recurses, and only the relation's
  owner sees its refusals (core refuses everyone else first, as without the
  hook). The hook holds no lock when it returns, except the one it takes for
  a change of the options below ([spec 15 §3.7](../15-staged-writes-and-caching.md#37-where-a-tables-write-mode-comes-from-2026-12-27)):
  a share lock held into
  core's own lock request turned two concurrent identical `ALTER TABLE`s on
  one heap table into a lock-upgrade deadlock (12 of 30 rounds; 0 with the
  lock released).
- **A write under a changed layout in one transaction is refused** (`55000`)
  before it touches the pending rows (`stage_slot` — the bound-capture
  rule, now for every staged entry), and rolling the DDL back restores
  them. For a legacy table this is reached by a type change core makes in
  place (`varchar(n)` → `text`, regress `managed_ddl`); an appended column
  is already refused at the DDL.
- **A rebuild is refused** (`0A000`) at the AM's create callback when the
  relation being created is a rebuild's replacement: `managed_ddl.c`
  counts the `ALTER TABLE` and `REFRESH MATERIALIZED VIEW` statements
  running at every nesting level — SPI included, where `ActivePortal` would
  name only the outer statement — and the replacement is recognized by
  core's naming (`pg_temp_<the source's OID>`, `make_new_heap`) together
  with the `AccessExclusiveLock` the running statement holds on that
  source, whatever its access method (`SET ACCESS METHOD` rebuilds into
  this one). So a rebuild under a `DO` block or a PL/pgSQL `EXECUTE` is
  refused too (before this rule that path reached `pfree called with
  invalid pointer`), refreshing a lakehouse materialized view
  (`make_new_heap`'s other caller) is refused instead of running silently,
  and a managed table an event trigger creates inside another table's
  `ALTER TABLE` is not mistaken for a rebuild (regress `managed_ddl`). Changing the access method of a managed
  table is refused in both directions (`0A000`, the hook): the rebuild
  copies heap rows, and a managed table has none to move; for a managed
  partitioned table, where core would change the catalog alone, the change
  is refused with that reason, so a hierarchy does not end up with tables
  of two methods (regress `managed_ddl`). Observed before
  the rule: a staged table read as empty under its new column layout, the
  empty rebuild replaced it, and every row vanished while `count(*)` still
  answered from the ledger.

Receipts: regress `managed_ddl` (RED on the base: `0 rows` after each of
`ALTER COLUMN TYPE`, `ADD COLUMN` and `DROP COLUMN`; GREEN as the rules
above, refusals through an inheritance parent included); a heap table in
the same database keeps its ordinary `ALTER TABLE`.

### Changes need every column

*(2027-01-01)* `UPDATE`, `DELETE` and `MERGE` write each file with a changed row
anew, with the columns that the managed table declares. Before this rule the
values of every other column were lost in all rows of such a file, without a
message. That took a table attached with fewer columns than the lake table, a
local `DROP COLUMN`, or another engine that added a column later.

- **The statement is refused** (`0A000`) at its first row of the lake, in both
  write modes. The writer opens there, and its columns are compared with the
  lake table's schema, which the catalog commit then asserts. It costs no
  request. The error names the columns; a character that the database encoding
  lacks is shown as its number (`\6570`). By then no table of the transaction,
  managed or foreign, is committed, and the refused one has stored nothing.
  After `ROLLBACK TO` a savepoint the transaction goes on. The commit checks
  again before it reads a file to write it anew.
- **It does not depend on which rows go.** A change that takes all rows of a
  file is refused as well, since whether it does is an accident of the layout.
  `INSERT`, `TRUNCATE`, `publish_staged` and a change that meets no row of the
  lake are allowed: they copy nothing. A new row reads `NULL` in the column.
- **Two ways out**, in the error's hint. Attach the lake table to another
  managed table that declares every column, and for a staged one call
  `lakehouse.adopt_base`. Or drop the column from the lake table: the files may
  keep it, and a copy leaves it out. `ALTER TABLE ... ADD COLUMN` is no way
  out, by the rules above. Neither is a declaration of a struct, list or map,
  which a managed table cannot read, or of a `fixed[L]`, which it cannot write.
- **`DROP COLUMN` gives a NOTICE** of this on a table with an identity. It is
  not refused: dropping the column here and then in the lake is the way to
  retire one. The NOTICE needs a session that has loaded the library. Without
  `shared_preload_libraries` a session loads it with its first use of a table or
  function of the extension. If `DROP COLUMN` is that first use, no NOTICE comes.

Two limits of the writer's open belong here. It also refuses a lake table with a
required column that the definition lacks
([module 05b](05b-fdw-direct-writes.md), §7 item 8).

- **`TRUNCATE` opens the writer at the commit only**, so that refusal comes
  there. Foreign tables commit before managed ones: rows that the same
  transaction inserted into a foreign table are in the lake by then and stay.
  The error names these tables. This holds for every error at that point
  ([spec 07 §2](../07-transactions.md)).
- **A publish whose reply was lost** is settled by the next one, which must open
  the writer first. If another engine makes an undeclared column required, or
  sets `encryption.key-id`, in between, the next publish is refused and the rows
  stay unpublished until that is undone. None is lost or written twice. Format
  version 3 and partitioning have the same effect.

`rewrite_data_files` had its own check and refuses an incomplete definition with
every strategy. Fixture `undeclared-columns-check.py` runs each statement in
both write modes.

### Identity, write mode and lifetime (2026-12-08, extension 1.35)

Three further rules from the reviews of the column-layout guards (spec 22's
open-gap rows), plus the crash they surfaced. Each is a refusal applied where
the column-layout rule is applied (the named relation, its inheritance
children and partitions when the statement recurses, the owner only; a
capture-bound table is left to the certified publication path).
*(Superseded 2026-12-27 for the identity keys and `write_mode`: they are
checked on the relation whose options core changes and on no child or
partition, since `SET` and `RESET` never recurse.)*

- **The identity keys are fixed with the layout.** `SET (table | endpoint |
  warehouse | s3_endpoint = …)` is refused (`0A000`) once the table has an
  identity or any legacy segment: its rows were written for the remote table
  those keys name, and re-pointing them makes the next scan project another
  table's files by this table's column list (probed: `SET (table =
  'ns.other')` on an attached table went through unrefused). A `RESET` of a
  key that is set is the same re-pointing by omission, refused alike; a
  `RESET` of a key that is not set is core's no-op. A table without an
  identity may still take one (`SET (table = …)` on a fresh table), with all
  its keys in one list: each list of a statement is checked by itself.
  *(2026-12-27: the option's own validation now comes first. On a table that
  got its identity from `lakehouse.attach_table` and has no `table` option, a
  `SET` of another key alone is refused with `22023`, `the "table" option is
  required`.)*
- **`write_mode` cannot flip under unpublished staged rows.** A staged
  table's scans read its unpublished rows from the ledger; under another
  mode they read the catalog base instead, and those rows vanish from every
  scan until the option is set back (probed: `SET (write_mode = 'cow')` on a
  table with two unpublished rows went through unrefused). `SET` to another
  mode, or `RESET` of a set option (the row, then the session GUC decides), is
  refused (`0A000`, hint: publish first) while unpublished staged rows exist.
  `SET (write_mode = 'staged')` is no flip for such rows: it pins the read path against
  the GUC and is allowed — the way to protect a table from a session that
  changes `lakehouse.write_mode`. *(2026-12-27, extension 0.13: the table's
  row can hold the mode too, and is read where the option is not set. A
  `RESET` of a set option that falls to `staged` in the row is no flip and
  is allowed; one that falls to `cow` there, or to no value, stays refused.
  Both the statement and `lakehouse.set_table_option`, which keeps the same
  rule for the row, check under a lock that keeps writers out;
  [spec 15 §3.7](../15-staged-writes-and-caching.md#37-where-a-tables-write-mode-comes-from-2026-12-27).)*
  The check reads the value as core stored it, so `staged` without quotes
  is the pin too. A bare number, or a value omitted entirely, is no mode:
  with staged rows it is the same refusal, without them the table's next
  scan refuses the value. *(Superseded 2026-12-27: the check read the
  statement's own value and took only a quoted one for a mode.)*
  A namespaced option (`toast.…`) is core's and is never one of ours. `auto_publish` is free to change. The
  session GUC itself keeps resolving the mode of a table that has no option
  (the contract `count_elision` pins), so a table with staged rows and no
  option still reads under whatever the session sets: pin it.
- **A dropped table takes its legacy ledger rows with it.** The `sql_drop`
  trigger deletes, for every dropped table, its legacy `lakehouse_delta_segments`
  rows (`authority_id IS NULL`) beside the v3 tombstones, the attach row and
  the capture state it already removed (1.35 composes 1.34's tombstone
  collector with this): nothing unreachable is left for the publisher's
  discovery (it selected a relid nothing could open, cycle after cycle),
  and a table created under the same name never sees them (it has a new
  OID). Unpublished staged rows go with the table they belonged to, as
  TRUNCATE already does; published data stays in the remote table's
  history; capture-bound rows stay with the certified publication ledger.

**A scan's rows are formed in the slot's context (crash fix).** Scan slots
are heap-tuple slots (ANALYZE copies sampled rows and sorts them by ctid),
and a row's heap tuple is stored with the slot owning it — the slot frees
it at its next clear. `lakehouse_store_slot` formed that tuple in whichever
context was current. In an executor scan that context outlives the row; in
`ATRewriteTable`'s validation loop — `VALIDATE CONSTRAINT`, `ATTACH
PARTITION` — core evaluates in the per-tuple expression context and resets
it every iteration, so the tuple was freed under the slot and freed again
by the next `ExecClearTuple`: a double free that corrupts the allocator in
a release build (the next statement, anywhere, crashes — the server
segfaulted on the statement after the DDL) and trips `pfree called with
invalid pointer` under assertions. The tuple is formed in `slot->tts_mcxt`
now, which lives exactly as long as the slot. With it, `VALIDATE
CONSTRAINT` and `ATTACH PARTITION` of a staged managed table simply work
(ATTACH reads the partition through the parent, routes inserts to it, and
DETACHES; partitioning of managed tables was never the problem).

Receipts: regress `managed_ddl` (each refusal; the allowed pin, the fresh
table's identity, `RESET` of an unset key; `VALIDATE CONSTRAINT`, ATTACH
into a managed parent, routing, DETACH; the dropped table's ledger rows
gone) and `count_elision` (the flip refused; a cow table from creation
keeps the `08000` behavior the flip used to fake; a cached plan follows a
free flip on a table without unpublished rows). RED on the base: the
crash — under assertions `pfree called with invalid pointer` inside the
validation scan; in a release build a segfault on the next statement — and
the three unrefused statements above.

### Logical dump and restore (2026-12-09, probed)

A managed table's identity is a row of `lakehouse.managed_tables` keyed by
the table's OID, its unpublished staged rows are rows of
`lakehouse.lakehouse_delta_segments`, and a logical dump carries neither:
extension tables are not dumped unless marked as configuration, and only
the ledger identity sequence is. What `pg_dump` carries for the table is
its definition — the access method set around `CREATE TABLE`, its
reloptions — and a COPY of what a scan returns, the published base beside
the unpublished delta; and, by PostgreSQL's rule for user mappings, every
option of each mapping verbatim, the secret included. The fixture
[`managed-dump-restore-check.py`](../../../src/test/lakehouse/fixtures/managed-dump-restore-check.py)
pins what follows (CI):

- **The restore refuses the table's rows.** `COPY … FROM stdin` into the
  restored table fails — `managed table t has no lakehouse identity` — one
  error, and the table lands empty; a scan or an INSERT on it is refused
  the same way, and that error's DETAIL and HINT now say what happened and
  what to run. A dump of the restored database fails at the table's COPY
  the same way.
- **The identity was re-made by hand — until it travelled by name
  (extension 1.39).** The attach row is keyed by OID and no OID survives a
  restore, so `attach_table` now writes the same facts by NAME as well, into
  `lakehouse.managed_table_attachments`, a configuration table `pg_dump`
  carries; `lakehouse.reattach_dumped_tables(server => NULL)` rebuilds the
  attach rows from it after a restore — for the tables the caller owns, a
  record skipped with a WARNING when its table is missing, not a managed
  table or not the caller's, and the call refused as a whole when a record's
  server does not exist — and ROTATES the carried ledger identity itself
  when the ledger has produced no segment (a restored one; a ledger that
  already holds segments is left alone with a WARNING naming the rotation).
  The record follows a table RENAME, a SET SCHEMA and a renamed schema (the
  DDL hook's bookkeeping after the statement; a stale record already under
  the name a statement produces is replaced) and dies with the table, and
  with a dropped schema, empty or not (the drop collector). The record
  keeps the server's catalog name. `attach_table` refuses a temporary table
  (extension 1.41), by the relation's own persistence: a temporary table's
  toast relation and another session's temporary table, named by its
  namespace, are refused alike. It ends with its session, while an identity
  — the attach row and the rows staged for it — would stay in the catalog,
  and before 1.41 both outlived the table; a temporary table takes no
  by-name record either. The writer refuses one too (extension 1.42): an
  identity named in `WITH` options on a temporary table is refused at the
  first write, before a row is staged. The function reads the catalog under
  its own `search_path`, refuses by OID a relation the caller's `regclass`
  no longer names, a relation that is not a table (a view, an index, a
  toast relation: `42809`), and a NULL target, identity or server
  (`22023`); a record naming
  a temporary table, as one written before 1.41 refused them can, is
  skipped by `reattach_dumped_tables()`. Every
  table the extension's scripts create is heap, whatever the session's
  default access method. Pinned: the CI
  dump/restore fixture's second restore — the records in the dump under a
  renamed table's new name, one call, the rotation, `adopt_base` with no
  refusal; regress `managed_reattach` (a hand-made restore, every skip, the
  RENAME/SET SCHEMA/schema rename — the last over a stale record under the
  new name — a SET SCHEMA to the table's own schema, which is core's no-op
  and leaves the record, a partitioned parent, a quoted name off the
  search path, a temporary table's refusal, a table named like the
  catalog's ahead of `pg_catalog` in the caller's `search_path`, a dropped
  schema, a server named past
  its name's length, the drop). For a
  dump taken before 1.39 the hand-made route stays:
  `lakehouse.attach_table(t, 'ns.table', 'server')` per table from the
  remote name and the server recorded outside the dump — and for a dump
  taken at 1.39 or later restored into a database whose extension is still
  older, where the record's COPY fails, loudly, because its table does not
  exist there: run `ALTER EXTENSION lakehouse UPDATE` before restoring.
  The server and its options come back with the dump; the mapping's
  credentials too, verbatim, so the dump text is as sensitive as they are.
- **The settings in the row travel with the identity (extension 0.15).** What
  `lakehouse.set_table_option` keeps in the attach row (`write_mode`, the
  publish options, the writer options) is also in the by-name record, in one
  `settings` column. A trigger on `lakehouse.managed_tables` copies them there
  when an `UPDATE` changes them, whoever makes it, also while the table's
  schema is being renamed. An `INSERT` is not copied: after a restore the new
  row is empty and the record has what it is to get. A publish moves the base
  in the same row, changes no setting and does not write the record.
  `lakehouse.table_row_settings` has the one list of the names.
  `reattach_dumped_tables()`, and `attach_table` by hand where the record
  names the same identity and the row has no settings yet, set each of them
  again through `set_table_option`, so with its checks and locks: `write_mode`
  takes `ACCESS EXCLUSIVE` on the table. The two publish limits are checked
  each alone: with a table option beside it a row can turn both rules off,
  which `ALTER TABLE` admits, and the table comes back as it was. A table that
  the row makes staged has no recorded base after a restore and reads none of
  the lake's rows until `adopt_base`; the call warns for each. The identity is
  compared by its text, whatever the server. A setting that is refused, or
  whose name this version does not know, fails the call with nothing attached.
  A notice would leave a table that looks like any other and writes or
  publishes another way. `pg_dump --schema-only` has no rows of the record, so
  neither settings nor identities, and `-n` or `-t` has them only with
  `-e lakehouse`. A dump from before 0.15 has no settings,
  and the update to 0.15 takes over those that the rows hold. *(Superseded
  2026-12-27: they were not carried, and the restore said nothing. A table
  staged by its row alone wrote to the lake, and one with `auto_publish` in
  its row was not drained.)* Pinned: step 11 of the fixture (set under 0.13,
  updated, dumped, restored by either route, written and published; the
  restore into an older extension, which refuses the records) and regress
  `managed_reattach`.
- **The dump's rows are duplicated.** The dump carries the
  published base beside the unpublished delta in one COPY block, which the
  restore refuses. Loading that block only after re-attaching (a second
  restore section, or by hand) stages all of it, and published it is the
  restored database's own snapshot under either identity: the base rows
  the block carried stand DUPLICATED beside the published ones (pinned:
  `1,1,2,2,3` under the carried identity, then `1,1,1,2,2,2,3,3` once the
  same load is published again under a rotated one). Under the carried
  identity the source's carrier lists the restored segment's id for other
  rows, so it is foreign by content (the next point). **Publish every
  staged managed table before a logical dump** (`lakehouse.publish_table`):
  with nothing unpublished there is nothing to duplicate. (Until
  2026-12-17 the load was reconciled away under the carried identity and
  LOST; see Superseded.)
- **A re-attached staged table read nothing until it published — and a
  publish with nothing staged is a no-op.** A staged table reads the
  published base its pointer names — `managed_tables.base_snapshot_id`
  (extension 1.38: the publisher sets it at the end of every publish to the
  newest, by ancestry, of the snapshots that publish committed or found
  already landed and of the current base; `adopt_base`, a truncate, a
  binpack rewrite and a direct commit built on it move it too,
  [doc 15 §3.6](../15-staged-writes-and-caching.md#36-update-delete-and-merge-on-a-staged-table-2026-12-26)). An explicit pointer, because no rule over
  the ledger's published segments orders them by publish time: segment ids
  are minted at staging and need not commit in order (a lower id can be
  published after a higher one), and snapshot ids are not ordered across
  engines (this stack's legacy publish mints them from the clock, the
  bound transports and other engines at random). Until 1.38 the rule was
  the numerically largest published snapshot id, which hid a table's own
  freshly published rows behind an adopted base that outnumbered them; a
  relation without a pointer (published before 1.38 and not since, a
  ledger written by hand, an installed SQL without the column) still falls
  back to it (regress `managed_adopt_base` pins both: the pointer wins
  over a larger id on another segment; without one the largest id is
  read) — and the restored ledger had none, so the table showed only its
  own writes; with nothing staged
  `publish_table` answers `(0, NULL, 'no change')` without touching the
  catalog and moves nothing (pinned), so it took one write and one publish
  to move the base. A fresh staged table attached to an already-populated
  remote table behaved the same way. **Adopt the published base
  (extension 1.38):** `lakehouse.adopt_base(t)` records a zero-row published
  marker whose snapshot is the catalog's `main` head — a local ledger row;
  the catalog is only read — and returns that snapshot, and the
  table reads its published rows at once — the re-attached table and a
  fresh one alike (pinned; the CI dump/restore fixture also pins that a
  publish itself records the pointer, that a publish which only reconciles
  leaves it at the carrier it reconciled, and that a lost flip — the ledger
  calling an emitted segment unpublished again, the pointer a snapshot
  behind — is repaired by the next publish, which emits nothing). For the table's owner; refused for a table with
  capture state (it reads through its enrollment), for one that does not
  read in the staged mode (nothing consults the ledger's base), without an
  identity, while the table has unpublished staged rows (`publish_table`
  moves the base itself), for a table with a time-travel pin, and under the
  next point's condition — each with its SQLSTATE, message, DETAIL and
  HINT pinned by regress `managed_adopt_base`; the enrolled table's refusal
  by the capture-binding fixture; the two that need the catalog — a remote
  table without a snapshot (`0A000`) and the carried identity's carriers
  ahead (`55000`, its hint naming the rotation) — by the dump/restore
  fixture, by SQLSTATE.
- **The ledger identity travels, and the restored database's segment ids
  meet its earlier carriers.** The dump carries the source's ledger
  identity (the configuration sequence of spec 15 §4.3.1), and the
  restored database's segment ids start at 1 again — so under the carried
  identity its first `publish_table` finds its segment id listed by an
  earlier snapshot of that identity. Rule 1 reconciles a segment only
  against a carrier whose digest of that segment this ledger's row
  reproduces ([A ledger rewound under its
  identity](#a-ledger-rewound-under-its-identity-2026-12-17)); the
  restored rows do not, so the carrier is foreign, a WARNING names it, and
  the rows publish as the restored database's own snapshot (pinned: the
  receipt names a new snapshot, the WARNING names the source's). Spec 15
  §4.3.1 names the fork case; a logical restore widens it — the ledger
  that would hold this database's own earlier attempts does not travel
  either, and rows staged byte-for-byte as an earlier carrier listed them,
  under the same ids, would still reconcile against it — so **rotate the
  identity after every logical restore, the source alive or not**:
  `SELECT lakehouse.ledger_identity_rotate();`. Rotated, the next publish
  is the restored database's own (pinned). `adopt_base` names the condition
  (pinned): it is refused while the table's history carries a snapshot of
  this database's ledger identity naming a segment id AHEAD of the ledger's
  highest (`lakehouse.ledger_max_segment()`) — a live ledger never carries
  one, its ids only grow; a restored one restarts below its own history.
  The refusal is a reminder of the rule, not its substitute: a restored
  ledger that has already staged as many segments as its earlier life
  carried is not caught — nor one whose identity sequence ran past that
  mark on rows that rolled back, since `ledger_max_segment()` reads the
  sequence — and a carrier that retention pruned from the metadata is
  invisible to it. **Rotation after every logical restore is the rule.**

The procedure: publish every staged managed table, dump; after the
restore `SELECT lakehouse.reattach_dumped_tables();` — the attach rows
rebuild by name and the carried identity rotates by itself while the
ledger has produced nothing — then `lakehouse.adopt_base(t)` per table: it
reads its published rows (pinned: the fixture's second restore, one call
and no refusal). Before 1.39 the identity was re-made by hand after a
manual rotation (`lakehouse.ledger_identity_rotate()`, then
`lakehouse.attach_table(t, 'ns.table', 'server')` per table), and before
1.38 the last step did not exist and the table read nothing until a write
of its own was published. Do not load the dump's
COPY block by hand to "restore the rows" — that is the third bullet's
duplication.

**Open — for the owner.** Of the three options taken on 2026-12-09, two
have landed — the published base adopted (extension 1.38, above) and the
table identity travelling with the table (extension 1.39, the second
bullet; the record is a configuration table keyed by name, since nothing
keyed by an OID survives a restore). One remains, a documented step until
a helper is asked for:

1. *Publish before dumping* — with nothing unpublished there is nothing to
   duplicate (the third bullet) — or a `publish_all` helper.

### A ledger rewound under its identity (2026-12-17)

A database can lose a stretch of its own history while what that stretch
published stays in the catalog: an archive restore to an earlier point, or
a promoted standby that had not received the primary's last WAL. The legacy
publisher sends before its own transaction commits, so a carrier can list
segments whose ledger rows recovery never sees. (A crash restart under
`synchronous_commit = off` was a third cause until 2026-12-17: the
publisher now flushes the WAL before it sends, so every segment it sends is
on disk first, assuming `fsync = on`; scenario M of the marker fixture pins it.) The ledger
identity survives both (it is a
configuration sequence, replayed like any other), and the segment identity
(`seg_id`, `GENERATED ALWAYS AS IDENTITY`) is rewound with the rest. The
ledger then issues the lost stretch's segment ids again, to other rows.
Spec 15 §4.3.1 rule 1 used to reconcile by ledger and segment id alone: a
new segment whose id a lost carrier lists was flipped published against
that carrier and its rows were never sent.

A carrier is this ledger's for a segment only when this ledger's row
reproduces the carrier's digest **of that segment**. A carrier of at most 256
segments stamps `pgdatalake.segment-digests`: one digest per entry of
`pgdatalake.segment-ids`, in the same order, each the first 8 bytes (16 hex
digits) of SHA-256 over the segment's `(seg_id, payload length,
sha256(payload))` triple. The emission computes them over the rows it
sends, so a genuine carrier always matches every segment it lists that the
ledger still holds: payloads are immutable. Judging each segment on its own
matters because recovery cuts a carrier's batch anywhere: a promotion that
loses the tail keeps the batch's older inserts and loses its newer ones and
the flip. The kept segment holds exactly the rows the carrier published,
so it reconciles to that carrier. The lost one's id, once issued again to
other rows, does not match, and its new rows are sent.

A batch of more than 256 segments stamps a compact note instead, with one
digest per 16 segments in id order
([15 §4.3.1](../15-staged-writes-and-caching.md#431-legacy-publish-protocol-content-derived-operation-marker)).
A segment is then this ledger's when its rows reproduce the digest of the
segment's group, which needs every segment of the group.

The legacy publisher keeps 48 bytes per emitted segment in its batch
buffer. It writes the id and byte length in network order and hashes the
same payload bytes it passed to the writer. After file rollover fixes the
sent prefix, the publisher chooses that prefix's group size and hashes
the whole buffer and each group. No marker query reads the ledger again.
During recovery, the publisher binary searches the sorted locked claims
and chains matches by carrier in first-seen order. The base check consumes
a set of distinct required snapshots in ancestry order. Finding the newest
one is insufficient until every required snapshot has been accounted for.

Rule 1 maps each claimed segment to the oldest carrier that matches it;
two carriers can match one segment only if the same rows were committed
twice, and either then records where they are. A (carrier, segment) pair
that does not match is foreign: the publisher raises a WARNING naming the
carrier, emits the segment, and arms the marker with the foreign pairs, so
rule 3 does not read that id of that carrier as an overlap. Its other ids
still are. A carrier that lands after the rule-1 pass is on no list: rule
3 still restarts at rule 1, which judges it. Every read of the pass (rule
1 and emission) runs on one snapshot taken after the
claim, so a segment committed while the publisher waited for the table's
lock is judged and sent with its rows (scenario L). The rows the lost
stretch published stay in the remote table: they were committed there, and
a staged table's published base reaches them once the next publish builds
on the head.

A carrier stamped before `pgdatalake.segment-digests` existed, or with a
malformed list, is judged by its `pgdatalake.input-sha256` over its whole
`pgdatalake.segment-ids` list: ours for every listed segment when the
ledger holds them all and their triples hash to the stamped digest, foreign
for each otherwise. A carrier with no digest at all is no stamp of this
protocol and is never ours.

Bounds:

- A reissued segment whose rows are byte-for-byte the rows of the lost
  segment it replaces matches. The catalog then holds exactly those rows
  once, which is what the ledger asks for.
- Eight bytes of digest per segment: a reissued segment whose different
  rows collide with the lost segment's digest would be reconciled without
  being sent. The chance is 2^-64 per reissued segment.
- Segments under one digest are foreign together when one of them was lost.
  The kept ones are then sent again and their rows read twice: up to 15
  segments for a compact note, and the whole list for a carrier stamped before
  the digests existed.
- The check is the legacy path's. A bound-transport attempt (04b) whose
  claim was lost with the tail has its own rule: its carrier is judged
  before the operation's first attempt, so a claim of exactly the
  carrier's members is confirmed there with no send, and from extension
  `0.4` a cut claim has the members the carrier holds adopted there and
  only its remainder sent. A member a carrier of this ledger lists is not
  sent again. The bound read still stays at its last certified pin below a
  carrier no attempt certifies
  ([04b, "A lost tail on a bound table"](04b-scoped-send-admission.md#a-lost-tail-on-a-bound-table)).
- Recovery does not move the segment identity past the lost stretch's ids.
  Reissued ids keep meeting the lost carriers until the identity passes
  them; each such publish hashes the ledger rows the carrier lists and
  logs the WARNING.
- A logical dump and restore without a rotation (above) is the same
  ledger with no rows at all: every segment it reissues is then foreign,
  and the restored database's segments publish as new rows rather
  than being dropped. Rotating the identity after a restore is still
  right for a fork that publishes beside its source.

Acceptance: `fixtures/legacy-publish-marker-check.py` scenario K rewinds a
ledger exactly as recovery leaves it (the lost stretch's ledger rows and
base pointer gone, the identity sequence back at its earlier value) and
publishes a reissued id first under a carrier that lists more segments
than the ledger holds, then under one whose whole list is present again
with other rows. Both publish as new snapshots and every row reads once,
and every carrier stamps one digest per listed segment. K3 keeps one
segment of a two-segment carrier and loses the other and the flip: the
kept segment reconciles to that carrier, the id reissued after it
publishes as a new snapshot, and every row reads once. K4 runs a lost flip,
a reissued id and the kept-beside-lost case against carriers stamped
without per-segment digests (a gateway strips the key), pinning the
whole-list judgement and its duplicate bound. G2 to G5 run a lost flip, both
kinds of note in one table, a group that lost a segment and a lost reply
against the compact note of a large batch.

### Rescanning staged rows

A serial TableAM rescan rewinds the current file cursor and both staged
row sources. It keeps the original scan session and retained ledger
payloads. The offline staged scan regression forces a nested-loop rescan
with committed and transaction-local duplicates. Its inner scans return
`[1,2,2,3,4]` and `[2,2,3,4]`. The baseline returned no rows on the
second pass. Scan teardown releases the Rust cursors and session, including
when a PostgreSQL error discards the executor context.
[Regression SQL](../../../src/test/regress/lakehouse/sql/staged_insert.sql)

### Compatible published pin

For managed current append reads, the pin decision precedes the first emitted row. The proof accounts for prior local publications as well as the newest claim. Within the statement's allowed candidate pins, the decision is:

```text
for pin in candidates_newest_first:
    membership = resolve_local_membership(pin, retained_ledger)
    if membership is incomplete or includes a segment invisible to this PG snapshot:
        continue
    overlay = PG-visible local rows whose segments are proven absent from pin
    return pinned_rows(pin) UNION ALL overlay
return consistency_error
```

The statement's own earlier commands follow the same visibility rules. An explicit historical published read uses the requested pin directly. A managed COUNT shortcut must produce the same multiplicity as the resolved scan.

#### Membership and visibility seam

The catalog-side proof supplies candidates in certified ancestry order for the
enrolled authority, table UUID, ref and local source lineage. Each candidate
carries an exact pin and either a complete included segment set or an explicit
unknown result. Completeness includes prior capture generations in that
lineage and source transactions the PostgreSQL reader cannot see. A provider
can assert an empty set only by enumerating the snapshots the catalog still
lists in that lineage and finding none that can contain the member. A window
it cannot enumerate is unknown, never empty. The enrollment anchor is the
exception: its additions are asserted empty on the enrollment's own proof
(`lakehouse--1.14--1.15.sql`), not by enumeration. Scope mismatch stops selection.
Unknown membership or retention loss permits trying an earlier candidate only
when its proof is complete.

The PostgreSQL-side observation holds the statement's original MVCC snapshot
and enumerates visible segment IDs with retained payload. Publication completion
can become visible at a different time from source INSERT. Compare the two
immutable identity sets before decoding or emitting rows. Reuse the selected
pin and overlay IDs for aliases, rescans and COUNT. Preserve separate own-command
visibility and require the complete vector for joins before output. Returning a
partial result would be a different consistency contract.

The [live decision fixture](../../../src/test/lakehouse/fixtures/managed-cut-check.py)
starts with ordinary bound INSERTs, two held PostgreSQL snapshots and a real
two-member append discovered through 1.9. The worker receives an independently
approved target. A mismatched approval produces zero catalog calls. The matching
send is accepted once and its catalog reply is withheld. Lookup verifies the
original intent and finalizes both segments. The fixture reads the verified
receipt and members from PostgreSQL, checks the actual parent and child in
Lakekeeper, and compares exact pinned rows with Trino. It captures the fresh
PostgreSQL view before local completion. After both source commits the child
contains `[10,20,20]`. The middle snapshot uses the retained parent and the
one visible member, yielding `[10,20]`. The old snapshot yields `[10]`.

The shared Rust ancestry adapter and cut selector make the decision in this
fixture. The fixture passes the real Lakekeeper `loadTable` metadata and the
approved route identity, using the persisted pre-publication pin as its
enrollment anchor. The selector consumes visible PostgreSQL segment IDs and
whether their exact payloads remain available. Candidate states distinguish complete
membership, unknown proof and expired pins. The selector checks exact IDs and
monotone append membership across the complete candidates.
It refuses a changed scope, contradictory proof, or the absence of a usable
cut. An older pin is usable only if each needed overlay payload remains
available. The output is one exact pin and sorted segment IDs. The fixture
compares its row multiset with the independent oracle and the pinned external
engine. [Selector](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/managed_visibility.rs)

#### Certified retained ancestry

The initial adapter certifies one Iceberg v2 `main` observation through a
positive retained enrollment pin. Its caller supplies the authority and local
incarnation from the approved route. It compares the reported table UUID and
root to the enrolled values and requires the explicit `main` branch to agree
with the reported current snapshot. It follows actual `parent-snapshot-id`
links with strictly decreasing sequence numbers, scoped manifest-list paths and
append summaries above the anchor. Snapshot order and numeric ID magnitude
have no bearing on ancestry. The bounds are 4,096 snapshot records and 512
chain pins, including the head and anchor. The adapter refuses missing or
detached anchors, duplicates and contradictory links, with no usable partial
chain on failure. The live fixture removes the parent record from the observed
metadata and also reverses candidate order to check both refusals before row
assembly. [Iceberg snapshots and references](https://iceberg.apache.org/spec/#snapshots)

The successful adapter accepts membership only in the certified chain's order.
An omitted pin has no usable membership.

#### Enrollment and ledger evidence

Opt-in extension 1.15 records the operator's independently verified retained
`main` pin in the first capture enrollment transaction. The existing
relation lock serializes capture, and the source ledger must be empty.
The private scope accessor requires the active binding, current source shape
and continuous scope across every generation in the enrollment lineage.
Rotation with identical scope retains the anchor. Returning to an earlier
route after a change leaves the proof unavailable. Upgrade leaves existing
bindings without inferred anchors. An empty remote table needs a separate
empty-base proof.

The original SQL snapshot supplies visible segment IDs, row counts and sealed
payload digests, including locally published rows. A fresh ledger observation
supplies edge additions for the independently certified chain. An edge is
complete only when one exact retained attempt agrees with the certified parent,
the verified snapshot and the digest of all its sealed published members.
The current bounds are 512 pins, 1,024 members per publication (256 for a
bound claim from extension `0.3`;
[04b, "A lost tail on a bound table"](04b-scoped-send-admission.md#a-lost-tail-on-a-bound-table)),
and 16,384
visible segments or cumulatively proved members. Indexed pin and segment
lookups serve these private accessors. The executor will still need to retain
actual payloads and protect object retention for the selected pin.

The finalized-edge accessor reports the accepted child as unknown before
local finalization. Its descendants also remain unknown. A read-only verifier
can prove one pending head above a complete parent. It binds the exact
retained body and complete sealed members to the certified parent/head,
schema/spec and scope. It validates the member digest, proposed snapshot
markers and one scoped manifest-list digest using the metadata already held by
the ancestry proof. The existing one-open-claim rule bounds the pending
case. An unavailable or unproved head leaves the earlier cut available when
it has complete evidence and retained overlay payloads.

The live fixture uses the approved route for one size-bounded metadata GET and
a separate committed read-only SQL observation for the pending attempt and
members. Each held snapshot uses the same catalog observation and no additional
catalog GET. The digest read uses a separate scoped S3 reader and a 1 MiB,
four-second limit. At the accepted POST barrier, old and middle snapshots use the
retained parent with the exact visible overlay. The fresh snapshot uses the
accepted child with an empty overlay while the ledger remains unfinalized.
Changed proposal bytes, a missing member and a changed manifest leave the head
unknown. A missing complete parent prevents proof. The test compares the
retained ledger before and after the decisions and then separately reconciles
through the publication lookup worker.

#### Scoped ledger reads

Opt-in extension 1.18 separates two private accessors. The fixture runs them as
the extension owner against the authorized relation and binding. Both operate
with caller privileges and revoke execution from PUBLIC. Application SQL roles
get neither publication evidence nor payloads through these entry points.

The caller runs `get_managed_read_pending_head` with a fresh committed ledger
snapshot after observing the certified catalog head. It returns the one scoped
pending attempt and up to 1,024 sealed member identities (a claim first
made from extension `0.3` holds at most 256), or NULL when the
edge has no unique evidence. It supplies bytes to the read-only verifier and
does not prove remote acceptance. The caller, rather than the stable SQL
function, supplies snapshot freshness.

After the selector chooses the overlay, the caller runs
`load_managed_read_overlay` under the original statement data snapshot. The
same snapshot covers scope, budget checks and payload loading. The loader
accepts up to 16,384 strictly ascending exact IDs and returns all their payloads
with sealed digests. It refuses an invisible or missing member or a batch over
the caller's row or byte budget. The current maximum is 65,536 rows and 8 MiB.
Neither the finalization status nor a newer source commit changes that
snapshot's visible bytes. The held-snapshot fixture loads the exact chosen
IDs and checks the resulting bytes again after native finalization.

This fixture qualifies the two ledger reads and their snapshot roles. The
overlay accessor sees binding state through the data snapshot. During
rotation, a fresh read refuses the old binding and a held older snapshot
refuses the successor. The accessor alone cannot detect a later committed
revocation of the binding it still sees. The executor must identify the
latest active binding and compare it with the original statement's scope
before loading bytes.

The executor must copy selected payloads into scan-owned memory and verify
SHA-256 of each copied payload against the sealed expected digest before
emitting any row. Rescans use the retained copy. The C executor also needs
to consume the shared [bounded observation](01-catalog-storage.md). It takes
the transaction-scoped hold of [retention](retention.md) since 2026-12-25. Reanchoring beyond retained history needs a
durable membership checkpoint. Before enabling expiry, serialize every
binding and anchor mutation including initial enrollment under the UUID
publication key and revalidate after acquisition. Online re-anchoring
remains a separate prerequisite for retiring an anchor during a cut.
*(Superseded 2026-12-19 in part: a bound table whose reads stopped below a
carrier a lost tail left is enrolled again, under an exclusive lock, at the
lake head the operator attests, by [04b, "A lost tail on a bound table"](04b-scoped-send-admission.md#a-lost-tail-on-a-bound-table)
stage 4. Re-anchoring while a cut runs is still not offered.)*

TableAM must additionally integrate own-command visibility and prove the whole
statement pin vector before first output. The baseline `0A000` from the bound
SQL path still holds for unadmitted and unsupported shapes; admitted scans
serve the cut since the executor slice landed (2026-11-23, status above).
Held snapshots exercise the selector under
real MVCC and leave application Repeatable Read support unqualified.

#### Native statement cut boundary

Start with one supported serial append-only base relation. The executor
keeps the PostgreSQL statement snapshot and normal permission checks. A
trusted, fixed SQL ledger call can read private proof data as the ledger
owner after those checks. Do not select storage credentials as that owner.
Derive the approved reader binding from the authorized relation and
current enrollment. Require the original snapshot to recognize that scope.
Both checks must succeed even after a prepared plan, credential rotation
or binding invalidation. Decline unsupported query shapes before output
until every bound relation can be preflighted as one statement cut.

Use one scoped catalog observation for certification and scan planning.
Obtain current binding, finalized edges and the one pending candidate with
a bounded fresh committed ledger observation. Restore the original executor
snapshot before loading visible segments and payloads. Copy the bounded
proof and payload data out of SPI before remote I/O. Rust only receives
owned or call-scoped values. PostgreSQL error cleanup stays on the C side.
Verify the payload bytes against the selected sealed digests and the
chosen pin against the enrolled source shape before installing the scan
state. A missing compatible pin, scope mismatch, unavailable payload
or unproved shape prevents the first row. Keep the legacy published-flag
loader outside this path.

The retained scan state owns the immutable pin, the ordered overlay
members, decoded readers and their resource lifetimes. Rescan rewinds its
base and overlay readers without another catalog resolution or ledger
selection. EndScan and the executor's error path release both. Portals
continue using their installed cut across fetches. The hold of
[retention](retention.md) protects the selected pin for the rest of the
reading transaction: through commit for `WITH HOLD`, after which fetches read
the tuplestore and open no object. Bound
COUNT continues to decline until it can preserve the same privileges,
snapshot and cut. **Reconciled 2026-11-23:** bound COUNT keeps its
ordinary aggregate — the executor's bound scan preserves all three, so
COUNT returns the resolved scan's multiplicity per held snapshot
(drill: 1/2/3 with one observation GET each). The metadata-only fast
path landed (#96): lakehouse.managed_count_cut(regclass) sums the
eligible v2 plan's manifest task rows plus the cut's overlay ledger
`row_count` (disjoint by construction), visible in EXPLAIN (VERBOSE),
and declines v2 delete-bearing plans, non-staged write mode and parallel
planning. A v3 anchor counts visible batches with an empty projection under the installed cut, validating field IDs and applying any selected DV. Add distinct
telemetry for the compatibility refusal,
origin timeout and oversized proof so operators can distinguish a safe
refusal from a slow authorized read.

#### Admission before the native cut

The first executor slice supports a direct, serial, append-only base scan.
Use statement-owned state after PostgreSQL's normal permission checks.
Derive the checked role from the scanned RTE's permission information.
Decline redirected permission identities, views, RLS, inheritance, joins,
parallel plans and unsupported own-command state before any origin request
until each has a separate qualified path. Plain EXPLAIN opens no objects.
Repeat permission and grant checks for each prepared execution.

An operator-approved Read enrollment binds the exact managed incarnation,
current capture generation, checked role, catalog route, table UUID,
`main` anchor, source shape and root. Resolve the scoped credential for that
role. Do not accept a PUBLIC mapping or a Send or Lookup grant. Treat a
same-OID mapping replacement as a credential change. A fixture holding the
ledger owner role cannot qualify this gate. Acquire and compare current and
original-snapshot scope before catalog access. Keep the execution relation
lock while verifying scope. Recheck the read grant and exact scope before
installing the cut.

Use one bounded Rust observation. Take the fresh committed proof snapshot
after observing the catalog so the proof can see the already-durable
intent for the observed candidate. Use explicit read-only SPI snapshots
and copy the bounded result before ending the SPI frame. The separate
fresh snapshot supplies finalized edges and the pending intent. The
registered executor snapshot supplies only visible segment metadata and
selected payload bytes. Restore the role, resource owner and snapshot
state on errors and release all owned handles. The first native smoke
must fail on the unchanged `0A000` baseline, then pass the lost-reply
fixture through normal SQL under an admitted reader role. Wrong or stale
grants must issue zero catalog and object requests. Exercise a nested SPI
caller and prove the next ordinary statement retains its original role
and snapshot after a forced proof error.

#### Native observation and exact-pin open

The internal C ABI starts with `pg_datalake_managed_read_observe` after
PostgreSQL has checked permissions and resolved the statement's approved
route, table UUID and root, authority and incarnation, retained `main`
anchor and enrolled Iceberg schema and spec IDs. The caller uses the current
static S3 credentials from the explicitly approved mapping, as in the
scoped FDW read profile. Expiring purpose-bound Read grants and provider
credential issuance require a separate admission gate. The opaque
process-local owner retains one bounded catalog/storage observation. For v2 it certifies the existing
append ancestry and exposes positive signed 64-bit pins in newest-first
order, including the retained anchor. It returns zero for an unavailable
pin index. The existing limits are 4,096 snapshot records and 512 ancestry
pins. Reading an index makes no provider request.

After the ledger owner has proved the statement's compatible cut,
`pg_datalake_managed_read_plan_cut` consumes the caller's owner slot and
plans the selected certified pin from its original metadata. A NULL hint,
descriptor and applied flag plan the cut without a pruning candidate
(the removed `pg_datalake_managed_read_plan_exact` wrapper, 2026-12-17). A pin
outside the certified chain returns a pin refusal. A selected snapshot
needs an explicit schema ID equal to the enrolled schema and the schema
used by the planner, with one matching schema definition. The ABI refuses
unproved or changed schemas before manifest I/O. A successfully planned
session owns the original root and uses the regular scoped scan and delete
loader. The caller applies its statement qualifications across base and
overlay and checks actual PostgreSQL source-column compatibility.
The stock FDW continues to use its observed current schema.

The consume call clears the slot even on error. Use
`pg_datalake_managed_read_observation_drop` to clear an unused owner and
`pg_datalake_scan_free` for a planned session. The C owner releases both on
its executor error path. The loopback ABI fixture observes one catalog GET
and one metadata GET, then exactly the selected manifest for an accepted
pin above 2^53. Bad schema, an off-chain pin and an unused owner make no
manifest request. V2 allows a later same-handle pending-head proof.
PostgreSQL still owns original-snapshot ledger visibility, payload and
object retention, statement-wide correctness and all runtime activation.

**V3 anchor admission.** The observation must identify the enrolled pin as both the current snapshot and the explicit `main` branch. The selected snapshot and current schema must identify the sole enrolled schema. The declared default partition spec must match the enrollment. The shared Rust kernel admits histories of unpartitioned and identity specs under the stable schema. The local tombstone path requires a single unpartitioned spec. Before exact planning, the ledger owner must select that single pin with complete empty membership and no segments visible under the original PostgreSQL snapshot. A pending append edge or a sibling cannot qualify. The scoped planner admits supported Parquet data and selected Puffin vectors. Parquet position/equality deletes produce a refusal before their payloads are opened. [Native ABI tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/ffi/managed_read_tests.rs)

The loopback TableAM fixture uses two enrollments, one with each pin as head. For the admitted reader, SELECT returned four rows at the parent and three at the child. COUNT agreed at each pin. Each COUNT opened both data files, and only the child required the Puffin container. A changed head failed after one catalog GET and one metadata GET. Under READ COMMITTED, two cursors declared before another backend committed a bound INSERT kept their original statement snapshots on first fetch. The row cursor and COUNT cursor agreed at 4 or 3 for their enrolled pin. Fresh SELECT and COUNT saw the local segment and returned `55000`. Removing required `b.parquet` made COUNT return `58030` even at the delete-free parent. *(2026-12-25: the same fixture now pins `LD001` there.)* The insert capture and native v2 publication protocol predate this reader. Managed v3 append or mutation overlays require their own membership and visibility rules. [SQL anchor fixture](../../../src/test/lakehouse/fixtures/managed-v3-delete-guard.py)

**Savepoint rollback.** A refused bound DELETE or a staged INSERT rolled back to a savepoint must leave the previous SELECT and COUNT readable in the same transaction. Both paths check the current enrollment and the live row and mutation state. An empty bookkeeping entry for the same binding can remain until transaction end. A surviving staged row still causes a new bound scan to refuse before origin access. A row cursor opened before a later local INSERT keeps its installed cut through its last fetch. The fixture checks both enrolled pins and targets only the second file's first row where two rows share the score 20. [Savepoint controls](../../../src/test/lakehouse/fixtures/managed-v3-delete-guard.py)

#### V3 evolved partition cut

The operator enrolls the current `main` pin and its default spec. Rust
checks the spec IDs, identity source bindings and partition field IDs at
metadata admission. The scoped Iceberg planner resolves each manifest's
own historical spec and each Puffin vector's target. PostgreSQL retains
ownership of grants, the original statement snapshot and the membership
proof. A read at this pin requires complete empty membership and zero
visible append segments. [Partition layout contract](02f-file-reader-dispatch.md#versioned-metadata-and-shared-physical-decoding) ·
[Kernel implementation](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/managed_visibility.rs)

On a Trino-written table with spec 0 and identity spec 1, the managed
reader returned the same eight survivors as the pinned FDW. Filtered
SELECT preserved both rows projecting to `id=3`, and the managed COUNT
plan returned eight. Both row and COUNT execution read the published
Puffin container. Cursors declared before a concurrent local INSERT
returned the original filtered rows and COUNT on first fetch after commit.
With that new segment visible to subsequent statements, fresh SELECT and COUNT returned `55000` after one signed table-metadata
GET. A granted experimental DELETE on the partitioned layout returned
`0A000`. A local tombstone present on that layout must cause both read
paths to refuse. [SQL parity and guard fixture](../../../src/test/lakehouse/fixtures/embedded-reader-fdw-check.py) ·
[Local mutation contract](../18-anvai-lake-dml.md#experimental-local-delete-at-a-v3-anchor)

**Predicate transfer after certification.** PostgreSQL can offer a serial
managed scan for static comparisons between an ordinary integer column and
an integer constant in a read-only SELECT. It supplies the field name,
expected Iceberg integer width, operator and exact value and retains the
original SQL filter. Security barriers, volatile scan filters and generic
parameter-only filters keep the ordinary path. Plain EXPLAIN shows a
`Lakehouse Cut Pruning Candidate` without opening the origin. EXPLAIN ANALYZE
reports whether the kernel accepted it and how many files were pruned.
`lakehouse.rowgroup_pruning` must be on when planning the candidate and when
installing the cut, including for a cached plan.

The host-neutral kernel accepts these hints for a certified empty v3 cut
with an admitted identity-partition history and for the stable v2 case
below. It binds every conjunct to the
selected schema before pruning files or row groups. Unusable hints yield the
full scan. Unknown integer partition values and inverted row-group bounds
retain coverage. Single-unpartitioned v3 reads need the full inventory to
resolve local tombstones.

For v2 file pruning, installation must select the exact pin with no overlay.
The [protected group guard](03c-managed-rls.md#typed-scan-hints)
uses a separate entry point. It can retain an overlay on the selected
pin because it preserves every task and reads the entire staged input.
Both paths bind typed predicates through Anvai Lake I/O. The original
integer API remains available for v3.

For ordinary v2 pruning, use the following checks. Build and
validate the whole task inventory first. Require a single unpartitioned
spec matching the enrollment, a stable schema without name mapping, no
deletes, and an exact ordered host descriptor. Every PostgreSQL attribute
must pass the v2 conversion test for omitting its values, including attributes
used by the filter. A potentially failing conversion anywhere keeps all
files. Only then apply the same late integer coverage filter as the embedded
reader, before building the scan session, its paths and its counts. Use the
full-schema footer check on opened files. Missing, inverted, unreadable or
unrelated bounds cannot exclude a file. SQL rechecks each retained row.
An old handle, a different selected pin, or a caller that supplies no
conversion proof keeps the original v2 inventory. The existing filtered ABI
has no host descriptor and therefore retains its old admission rules.
The PostgreSQL host owns privileges, MVCC, and the SQL residual. The kernel
owns physical coverage and the published delete masks. The existing unfiltered
ABI remains available to callers. [Matched signed I/O receipt](02f-file-reader-dispatch.md#versioned-metadata-and-shared-physical-decoding)

The scale qualification checks an equality, a five-band range and a range
covering every file at both SF1 and SF10. Use the all-file control when costing
a bound, since a valid candidate can leave physical coverage unchanged.
[Managed cut scale qualification](02f-file-reader-dispatch.md#managed-cut-pruning-at-sf1-and-sf10)

*(Superseded 2026-12-30: native selection previously returned a capped
prefix of the overlay IDs. That prefix cannot prove complete membership.)*

**Mixed reads.** [SP10b](06r-scan-predicates.md#mixed-v2-masks) requires
the ledger owner's membership proof under the original PostgreSQL snapshot.
Require a complete overlay before using its selection. A short output
buffer must fail before publishing a pin or any IDs. Verify payloads before
planning. Keep every published task and staged row. Exercise duplicates,
an overlay-only match, concurrent commit, rescan and missing input.
File pruning remains restricted to the base-only proof.
[Published host contract](02d-embedded-published-reader.md)

#### Published file scheduling after cut selection

Once exact planning selects the compatible pin, the TableAM can overlap the
authorized base files' Parquet footers using the same Rust cursor and PostgreSQL
instance budget as the FDW. It emits rows in the existing task order and applies
Iceberg deletes and the statement's verified overlay. A rescan drops cached
lookahead and reuses the installed cut. An eligible managed COUNT takes the
same data-file permits when it must read visible rows. PG-local overlay
payloads and manifest counts use their existing visibility and integrity checks.
The mixed-session fixture checks duplicate base and overlay values and admission
under a shared login. [Reader admission contract](02d-embedded-published-reader.md#setting-scope-and-capacity-across-connections)

For a future join-bound scan, first certify the cut on each managed input.
An overlay-only build key can match a published probe row. Include it before
completing the build or decline the bound. On the probe, apply kernel pruning
to the authorized published files and preserve the existing overlay scan and
exact join. Exercise both directions and rescan at the same cut before enabling
this path. [Shared tile contract](02d-embedded-published-reader.md#physical-tile-selection)

#### SQL executor acceptance

Status (2026-11-23): the first executor slice is wired in `tableam.c` —
admission runs at scan_begin under the ledger owner's context for the
checked role (`lakehouse.admit_managed_read`, grant table 1.18→1.19) and
declines catalog-locally, with zero origin requests, for parallel plans,
scan keys, RLS, inheritance, own staged writes and non-staged write modes.
Before the observation makes any request, install runs a zero-origin
statement-scope preflight: a reader whose registered snapshot predates a
binding rotation fails with the consistency error before the first
origin contact. Admission returns a canonical jsonb mapping-options
fingerprint. The fresh-proof frame does NOT re-run
`admit_managed_read`: the function is VOLATILE, so a SQL function body
executes with `GetTransactionSnapshot()` (executor/functions.c) — in a
REPEATABLE READ scan that is the held snapshot, which would keep a
mid-window revocation invisible no matter which snapshot the caller
pushes. Instead the frame queries the grant row directly under the
registered fresh snapshot and refuses revocation, expiry, a swapped
mapping and a same-OID credential-option change (the jsonb
fingerprint), before any row is served. The pending-head proof is
head-only (the #88 verifier resolves the attempt against the certified
head): once the provider head moves past the accepted child, the cut
falls back to the retained parent with the full overlay. The cut itself
installs on the first fetch: preflight → observe → fresh-proof frame
(direct grant recheck, certified addition chain, pending-head proof) →
statement frame (registered snapshot: visible segments + payload
retention) → compatible-pin selection → digest-verified overlay load →
exact-pin plan. `lakehouse.managed_read_cut_evidence()` exposes the
installed pin, proof flag and overlay IDs of the current backend.
LANDED (2026-12-04, spec 22 follow-up Slice 1 — RTE-aware admission):
scans derived from views admit as the role core checked for the RTE.
An `ExecutorStart` hook (`managed_identity.c`) records
`RTEPermissionInfo.checkAsUser` per relation for the live execution and
`lakehouse_effective_role(relid)` resolves it (view owner inside a
definer's-rights view, session user otherwise). The bound path passes
that role as the `admit_managed_read` reader and resolves the
`purpose=read` mapping as the same identity the FDW face would use; the
fresh-frame recheck continues to reject mapping rotation, revocation,
prefix, region and option changes mid-scan. The staged ledger SPI runs
as the LEDGER table's owner under `SECURITY_LOCAL_USERID_CHANGE`. Every
managed scan the leader begins reads current capture policy as it begins,
inside a parallel section too (spec 22 follow-up 8, 2026-12-23): whether a
table requires a binding is read under a catalog snapshot, which core grants in
parallel mode. A worker's scan does not look up the active binding: it reads
the leader's plan, and relies on the leader's check.
A bound cut is always admitted outside parallel mode, because its proofs need
snapshots core refuses there. An `ExecutorRun` hook runs a statement without
parallelism when it holds a capture-bound table, or a
managed table with state only the leader can see. A bound scan that a nested
statement begins inside a parallel section is refused. The parallel-aware
CustomScan opens its leader scan at executor start, inside `ExecutorStart`,
where the identity lookup answers from the statement being started.
Receipt:
`managed_identity` (regress). Eligible bound COUNT now uses the same cut and the ordinary scan fallback. The retained object hold of [retention](retention.md) is taken by the cut since 2026-12-25; its two refusals, and its qualification against a removal, are still owed; a portal that outlives its transaction reads the tuplestore and opens no object. Separate telemetry for compatibility refusal, origin timeout and oversized proof is unchanged by this slice.

Use a v2 Lakekeeper table with parent pin `P` containing `[10]`. Hold one
PostgreSQL snapshot before both source commits and another between them.
Commit two segments `A` and `B`, each containing one row with value `20`.
Publish both as one append on child pin `C`. Use the catalog reply-loss
barrier after the single accepted POST and before reconciliation or local
finalization. Independently observe `C` in Lakekeeper and check that the
claim's `verified_snapshot_id` is still NULL. Run ordinary serial TableAM
SQL at the barrier and repeat after finalization.

| PostgreSQL snapshot | Exact selected pin | Exact overlay segment IDs | Sorted rows |
| --- | --- | --- | --- |
| Before both source commits | `P` | empty | `[10]` |
| Between `A` and `B` | `P` | `[A]` | `[10,20]` |
| After both source commits | `C` | empty | `[10,20,20]` |

Record the real parent and child IDs, actual SQL scan pin and overlay IDs
through the test harness. Row equality alone leaves open which cut the SQL
executor used. Validate the published pins separately with Trino. Hold the
same statement open for a forced rescan, change the observable catalog head,
and prove that the rescan uses the original pin and payloads with zero
additional catalog resolutions. Remove the compatible parent or the needed
overlay payload before opening a fresh older-snapshot scan. A simple
`SELECT id` cursor must report a consistency error by its first fetch, with
zero rows emitted. Keep separate logs for provider request counts, exact
pin and member evidence, and SQL results. The native scan milestone uses
held snapshots as test controls. Qualify application transaction isolation,
joins and managed COUNT through their own gates.

- Run the managed overlay vectors with a fake published view and ledger membership responses. Verify older base/new ledger, new base/stale ledger, future operation and unknown-membership cases. Assert exact rows, including duplicates.
- Run `mixed-visibility-claim` through pin selection and ordinary SQL scans. Two segments share one verified publication. A reader between their source commits falls back to the retained parent and adds just its visible segment. Dropping that parent gives an explicit consistency error. A reader after both commits can use the published pin directly.
- SQL regression for 65 relations, nested SAVEPOINT rollback, prepared plans, ordinary roles/RLS, mode change, relid reuse and catalog outage. Isolate a provably empty offline case to exercise staged reads during an outage.
- Two sessions plus a controlled publication barrier verify one compatible cut per statement, stable rescans and no lost or double-counted rows. Compare COUNT fast path against the ordinary scan. Gate higher isolation levels separately.

#### RC statement-isolation campaign (landed 2026-11-24)

The Read Committed campaign lives in the lost-reply drill as the
`rc-statement-campaign` case (autocommit reader session — each
statement its own transaction, the true RC shape):

- **rc1/rc2 — fresh cut per statement, stable conservative outcome.**
  After an external Trino publication moves the head past the certified
  child, each subsequent statement re-installs (one observation GET
  each) and lands on the SAME conservative retained-parent fallback
  with its proven overlay — external rows are unprovable and stay
  excluded until a qualified publication proves them. The pin is stable
  across statements; the per-statement freshness is in the re-install.
- **rc3 — portal-suspended statement, no lost or double-counted rows.** A cursor
  over a self-join suspends the statement after the cuts install; the
  head moves; the resumed statement keeps its installed cuts (zero
  re-resolutions) and the join multiset equals the resolved view's
  multiset squared (M[v]² pairs per value v — the overlay's
  duplicate-valued rows are distinct rows and pair accordingly). Each
  scan descriptor re-observes and its pure selector resolves a
  compatible cut — identical observations yield identical cuts
  (two observation GETs for a self-join); a shared per-statement
  cut cache is a follow-up optimization band.
- The RR held-transaction counterpart is the drill's held-snapshot trio
  plus the rescan-retained-cut case (same fixture); the two campaigns
  together cover both isolation postures of the release candidate.

## Column projection on a certified cut

For an eligible managed CustomScan, PostgreSQL collects the base
attributes used by its final target and executor qualifications. This includes
columns used only for a residual filter or needed by a parent join. The
executor checks that the current capture binding agrees with the cached
path before accepting its candidate. Ordinary cut admission, grant checks
and pin selection still run at execution.

An integer predicate is independent of the ability to read fewer columns.
When no pruning hint is available, allow projection for a single managed
relation in a read-only query block, including a set-operation input. A
residual such as `IS NULL` still runs in PostgreSQL. An independent base
scan in a read-only inner join or a pulled-up positive semi join can use the
same path. Each alias supplies its own fields. The block must contain multiple
base relations. Exclude remaining outer or anti joins, lateral inputs, row
locks, row security, volatile join-tree conditions and parameterized base
restrictions. The pure inner-join gate continues to exclude sublinks and
parameters. A semi-join block can retain the parse-time sublink flag after
PostgreSQL has already pulled the subquery up. Inspect its preprocessed
join tree, target list and HAVING expression. Decline surviving SubPlans
and parameters there, except a locally registered scalar InitPlan output
with a single output and no direct input parameters. A relation with a
parameterized base restriction still declines projection-only admission.
PostgreSQL evaluates the scalar and the exact joins. The reader receives
only required fields from this optimization. The planner checks block-wide
eligibility once per root. Whole rows, system columns and full-width reads
retain their existing paths. An overlay or incompatible descriptor can
still force full-width execution on a prepared plan.
[Switch and scale qualification](fixtures/sf10-gap/managed-semi-qualification.md)

The TableAM delays building the candidate's slot map until the exact pin is
selected. Narrowing requires a delete-free inventory, no local tombstone or
selected overlay, and a complete PostgreSQL descriptor that agrees with the
pin's ordered names and Iceberg types. The shared reader admits a v3 cut
under its physical field ID rules or a stable v2 cut without an Iceberg
name mapping. For v2, each opened Parquet footer proves every logical
field's presence and type using the stable binding rules. The same footer
supplies the projected ranges. A missing or incompatible field raises
the existing schema error even when the query omits that field. The check
reuses the existing name lookup for legacy files without field IDs.
For both v2 and v3 the host can omit boolean, integer, bigint, real and
double precision. The descriptor and footer checks establish the Iceberg
type. A numeric column requires full storage coverage. Ordinary v2 cuts
may [decode decimal and filter columns first](06r-scan-predicates.md#reading-decimal-columns-first).
Only after validating all decimals in the batch can they defer other
total conversions or apply the final mask. A missing proof keeps the
rows for host conversion. Protected cuts retain all numeric conversions.
*(Superseded 2026-12-30: a matching precision and scale previously
allowed numeric omission. Malformed values can exceed that precision.)*
The host retains every other column even when the query omits it.
This preserves conversion errors such as a smallint overflow, an interior
NUL in a string, a length violation or an out-of-range date or timestamp.
For example, a scan requesting only the key of a table with a key, a text
label and a double retains the key and label and omits the double.

The slot map places the values at their original PostgreSQL attribute
positions and survives a rewind. Both versions use the full-width read if
the host cannot safely omit any attribute, the cut includes overlays or
deletes, or the descriptor disagrees with the pin. A v2 name mapping also
requires a full-width read.
Whole-row and system-column references continue through the existing planner
guards.

EXPLAIN reports the candidate column count at planning. EXPLAIN ANALYZE
reports the physical count after execution, including columns retained for
conversion. This can exceed the candidate count. Zero means no narrowing was
applied. Turning off row-group pruning after preparing a plan disables the
predicate hint. Projection of an admitted cut can still be valid on its own.
[Serving costs and scale qualification](08f-shadow-estimates.md#managed-cut-projection)
[Loopback SQL checks](../../../src/test/lakehouse/fixtures/managed-projection-check.py)
The [paired join receipts](fixtures/sf10-gap/managed-join-qualification.md)
compare identical joined SQL at SF1 and SF10. PostgreSQL supplies attribute
dependencies. The reusable reader still owns physical field binding and
selection of Parquet ranges.


## Superseded

2026-12-29 · The first staged store copied every live field as a C string
into one minimal tuple per row and counted tuples for ANALYZE. Even an ID
projection spilled unused text. Projected batches keep validation intact,
reserve retention across scans and count rows before batching.

2026-12-20. The multi-relation projection gate admitted only inner joins.
The semi-join qualification above admits independent scans after pull-up
and preserves exact PostgreSQL evaluation for duplicate and NULL keys.

2026-12-20. Projection without a pruning hint previously required one
range-table entry. The inner-join qualification above extends this admission
after [fixed-coverage controls](fixtures/sf10-gap/pinned-plan-controls.md#managed-join-projection).

2026-12-17. "A ledger rewound under its identity" named a crash restart
under `synchronous_commit = off` as a third way to lose a stretch of
history that the catalog keeps. The legacy publisher now flushes the WAL
before it sends a batch, so a crash can no longer lose a staging commit
whose rows the catalog holds; archive restore and lossy promotion remain.

2026-12-17. "Logical dump and restore" said that a restored database's
first publish under the carried ledger identity is reconciled against the
source's carrier, flipped there and LOST, because spec 15 §4.3.1 rule 1
reconciled by ledger and segment id alone. Rule 1 now also requires the
carrier's digest of each segment to match this ledger's row ("A ledger
rewound under its identity"), so those rows
publish as the restored database's own snapshot: duplicated beside the
published rows, as after a rotation, never lost. The rotation rule stands.

2026-12-17. The ABI call that plans a certified cut was named
`pg_datalake_managed_read_plan_exact`. That wrapper and its `_filtered`
variant were removed because no host called them; `plan_cut` with NULL
hint, descriptor and applied flag is the same call.

2026-12-13. The first managed predicate transfer deliberately kept the full
v2 inventory. A stable, delete-free, overlay-free v2 cut now qualifies after
inventory admission and descriptor proof. All other v2 reads retain that
fallback.

2026-12-13. The first implementation required a usable integer pruning hint
before it would project a bound cut. An aggregate or a null-only residual
then read every column even when the executor could prove the same narrow
descriptor. The independent projection path retains the original proofs.

2026-12-12. Previously a single omitted attribute outside the supported
v2 types forced a full read. Retaining that attribute in the slot map
preserves its conversion errors while still allowing other fields to be
omitted. The original v2 list excluded both floating-point types.


## Superseded · 2026-12-29

The initial staged reader rendered each row for a PostgreSQL callback.
That incurred per-row calls and kept buffering specific to one host.
The shared Arrow scan replaces that delivery path while preserving
the complete validation pass and the host visibility rules.
