# Anvai Lake heap CDC candidate

**Read** [shared contracts](00-integration-contracts.md) and [core pilot gates](08a-core-release-gates.md). **Own** decisions and tests for a candidate PostgreSQL heap ingestion connector and checkpoint store. The candidate can proceed independently of the fork or TableAM. Confirm catalog/writer dependencies before selecting a reusable upstream component. Choose the runtime and repository only after the first pilot evidence.

## Implementation

1. Start with normal heap transactions and a bounded initial copy tied to a logical-decoding consistent point or an equivalent source outbox. Keep source identity, transaction identity/location, ordinal and schema version. Advance a durable checkpoint only after downstream responsibility has been durably recorded. Define what the checkpoint protects across restarts and failover.
2. Deliver an append-only change stream first. Keep transaction boundaries and order per source stream, preserve deletes as events, and define INSERT/UPDATE images and replica-identity requirements. The event log exposes changes. A separate current-state projection must qualify key uniqueness, update/delete application and schema evolution.
3. Reuse catalog classification, writer validation and idempotent publication receipt semantics. A capture retry must preserve the same operation identity. Do not compete with PostgreSQL heap DML for correctness or redefine source transaction acknowledgment.
4. Monitor slot/outbox lag, WAL/disk retention, backfill progress, throughput, CAS conflicts and remote visibility. Apply bounded buffering and safe backpressure. Preserve pending acknowledged source events until recovery or a documented operator decision.

## Independent test package

- Fake ordered transactions plus initial-copy boundary, abort, reconnect, duplicate delivery and schema changes. Verify exact results and checkpoints.
- Restart after remote success before checkpoint confirmation. Prove idempotent handling with the same receipt contract. Test unsupported replica identities before data loss can occur.
- Compare with customer CDC and a qualified alternative on the same source workload. Measure commit overhead, lag, retained WAL, recovery and setup effort. Launch this lane after pilot demand and source-correctness evidence.

## Design proposal (2026-12-22)

*(Status: the owner confirmed the recommendation of this section on
2026-12-24: a trigger outbox first, with a decoding source as the candidate
for the step after it, decided as the first slice below says.
Superseded 2026-12-24: the status was "proposed, awaiting the owner's
confirmation". No code exists for
this module, and under the [release trains](../12-roadmap.md#release-trains)
none starts before train R2 passes its gate. This section does not set the
gate of train R3. It recommends a source mechanism for item 1 above, lists
where it departs from the brief above, and says what a first slice must
prove. Statements about the mirror are design; none has been run.)*

### The recommendation: a trigger outbox into a staged managed table

A mirrored heap table gets a row trigger. The trigger inserts one change row
into a **change table**: a managed table in staged write mode that opts in to
the publisher (`auto_publish`). The change row commits or rolls back with the
source transaction, and from there it is a staged append.

| Question | Trigger outbox (recommended first) | Logical decoding |
|---|---|---|
| Where it can run | Only where this extension, with managed tables, is installed in the source database | Against any PostgreSQL that offers logical decoding, a hosted service included |
| Moving parts per mirror | A change table and its Iceberg table, a sequence, a row trigger and a truncate trigger | A replication slot, a decoding worker and a stored position (replication origins can hold it when the worker writes into the same database) |
| How a change reaches the ledger exactly once | It is written by the source transaction itself | The worker stores its confirmed position in the same local transaction as the rows it writes, and advances the slot only afterwards |
| Order it can give | Per key across transactions; within a transaction, the last state of each key | Commit order, with transaction boundaries |
| What an idle or failed consumer costs | Unpublished segments in a heap table on the primary, unbounded until a bound is built | Retained WAL on the primary, unbounded unless `max_slot_wal_keep_size` or `idle_replication_slot_timeout` is set, and then at the price of an invalidated slot |
| Server settings | None | Logical decoding enabled. PostgreSQL 17 and 18 need `wal_level = logical` and a restart; the PostgreSQL this fork tracks raises the effective level with the first logical slot |
| Cost on the source | In every writing transaction: the change row with every column of the new image, its JSON encoding and one ledger row at pre-commit, and a lookup of the change table's identity on the first row | Close to none in the writing transaction; unchanged large values need not be decoded |
| A schema change on the source | Fails source writes until the mirror is rebuilt | Arrives in the stream and never blocks the source |
| Changes it cannot see | Rows written, or a table truncated, while a trigger is disabled | None, for a table in the publication |

The outbox is recommended first for one reason: after train R2 it needs no
new long-lived component (no slot, no worker, no position to keep), so it is
the smallest thing that can be qualified. It serves only a source that runs
this extension. A source on a hosted service is served by decoding or not at
all, and that, with the write cost above, is what would make decoding the
next step. The event format below is meant as the contract either source
writes: its columns are defined by what a consumer needs, and a decoding
source, which sees a transaction's changes in order, can number versions
itself.

### The change table

One change table per enrollment, with the source's columns plus these:

| Column | Type | Content |
|---|---|---|
| `_op` | `text` | `r` a row read by the initial copy, `c` insert, `u` update, `d` delete, `t` truncate, `e` the end of the initial copy |
| `_ordinal` | `bigint` | A value from the mirror's sequence, drawn when the trigger fires. The sequence has `CACHE 1`. Every `r` row has ordinal 0, below the sequence's first value |
| `_version` | `bigint` | For `c` and `u`: an identifier of the row version written, unique among the versions the transaction wrote to this table. The trigger derives it from the version's tuple identifier. Null otherwise |
| `_replaces` | `bigint` | For `u` and `d`: the identifier, formed the same way, of the row version replaced or deleted. Null otherwise |
| `_xid` | `bigint` | The source's top-level transaction |
| `_changed_at` | `timestamptz` | A time of the source transaction; the trigger writes its start time |

An `e` row draws its ordinal from the sequence, and an `e` or `t` row has
nulls in the source's columns. The change table declares no constraints.

An update writes the new row and a delete writes the old row. An update that
changes the key is written as a delete of the old key and an insert of the
new one; whether the key changed is decided on the stored bytes of the key
columns, not with the type's equality.

Enrollment refuses, before any trigger exists:

- a table without a primary key, and a primary key that is `DEFERRABLE` (see
  *Across transactions* below);
- a column whose type the managed type mapping does not admit
  (`lakehouse_rowcodec.c`), which today leaves out `jsonb`, arrays, enums,
  `interval`, network types, domains and a `numeric` without precision;
- anything but a plain table with the heap access method: no partitions,
  no inheritance. The argument below is about heap tuple identifiers.

### What the stream promises

- **Every committed change once, and no uncommitted change.** The change row
  is part of the source transaction, and publication does not duplicate a
  segment after a lost reply.
- **The last state of a key.** For one key, rows of different transactions
  are ordered by `_ordinal`. Rows of one transaction (one `_xid`) are not
  ordered: `_version` and `_replaces` say which of them is the last.
- **Transaction identity.** Rows of one transaction share `_xid`.
- **A transaction's rows appear together.** All change rows of one source
  transaction for one mirror become visible in one Iceberg snapshot. The
  consumer's rule needs it: a reader that saw part of a transaction would
  take a replaced version for the last one. It holds in the tree today (one
  ledger row per transaction and table, whole segments per snapshot), and
  the bound on staging and the capture path for ordinary writers, both
  below, must keep it.
- **Not promised: one order across keys.** Ordinals are drawn before commit,
  so a transaction with a smaller ordinal can commit, and be published, after
  one with a larger.

The argument for the last state of a key, which the first slice must test and which no
run supports yet:

- *Across transactions.* Two transactions that write one key are serialized
  by its row lock or by the primary key's index, and an AFTER ROW trigger
  fires after that wait, so the later writer draws the larger ordinal. This
  needs the index to make an inserter wait, which a deferrable primary key
  does not: its uniqueness check does not wait and is redone at commit.
  Hence the refusal above, and the trigger checks on each firing that the
  table's primary key is still the one enrolled and that its access method
  is still heap.
- *Within a transaction.* No number the trigger can read is the time of a
  write. Firing order fails when another AFTER ROW trigger or a foreign-key
  action modifies a row again before the mirror's trigger has fired for the
  first change. The writing command's id fails when a statement nested in a
  command, from a BEFORE trigger or a volatile function, deletes a key that
  the outer command then inserts: the nested statement has the larger id
  and writes first. So the stream does not order these rows. It records,
  for each change, the version written and the version replaced. A
  non-deferrable primary key allows at most one live version of a key, and
  every version the transaction ended is named by some row's `_replaces`,
  so at most one `c` or `u` row of the transaction for that key has a
  `_version` that no row of the transaction replaces. That row is the key's
  state after the transaction; if there is none, the key is absent.
- *Version identifiers.* A tuple identifier is unique among the versions a
  transaction wrote while the table keeps its storage: a version written by
  a transaction that is still running is not pruned, and rows of a
  rolled-back subtransaction are not in the stream. A `TRUNCATE` gives the
  table new storage or empties it in place, and either way its `t` row
  removes the rows written before it. A rewrite (`CLUSTER`, a rewriting
  `ALTER TABLE`) keeps the rows and moves them. So the trigger remembers
  the table's storage at its first firing in a transaction, and a firing
  that finds other storage fails the statement. The truncate trigger makes
  it forget, so that the next firing remembers anew; it recognises a
  truncate by firing, not by a change of storage. What is remembered is
  kept per subtransaction and goes back to its earlier value when a
  subtransaction rolls back, as the staged rows do. `ALTER TABLE … SET
  TABLESPACE` changes the storage and keeps the identifiers; the check
  fails a write after it all the same, which is safe.

The trigger function is one C function of the extension.

A current-state view applies the rule under
[Enrollment and the initial copy](#enrollment-and-the-initial-copy), with `d`
read as absence. That view is a consumer's query in the first slice. A
maintained current-state table needs mutations, which are train R4, so what
train R3's "mirrored into an Iceberg table" means with this design is a
change log plus that query. The log grows without bound in train R3:
snapshot expiry and binpack compaction reduce its metadata and file count
and keep every row, and dropping superseded change rows is a delete, which
is train R4.
*(2026-12-27: snapshot expiry is train R2b of the
[release trains](../12-roadmap.md#release-trains), and by the owner's
decision of that day R3 does not wait for R2b. Until R2b lands, expiry is
not available to a change table, which keeps every snapshot and file it has
written; binpack compaction stays in R2.)*

### Who writes the change row

The trigger function inserts as the change table's owner, the way a
foreign-key trigger acts as the referenced table's owner. A writer of the
source then needs no privilege on the change table and no user mapping. Both
triggers are created `ENABLE ALWAYS`, so they also fire for rows applied, and
for a truncate applied, by a logical-replication subscription.

This does not work in the tree today. A legacy staged write inserts its
ledger row at pre-commit as the session user, and the ledger grants nothing
to ordinary roles, so a non-superuser's staged insert fails at commit
([spec 22](../22-managed-vs-fdw-shapes.md) records the gap). The bound
capture path writes the ledger as its owner, but the publisher worker does
not drain bound captures. One of the two must change before a mirror can
have ordinary writers; it is listed as a prerequisite below.

### Enrollment and the initial copy

1. Create the change table and its Iceberg table. Nothing is locked yet,
   because this step waits on the catalog.
2. In one short transaction with a lock timeout: lock the source table
   against writes, create the triggers, and commit. No write is in flight
   across this commit, because the lock waits for every transaction that has
   written the table. From this commit every change is captured.
3. Copy the table in key-range batches, each in its own transaction that
   takes its lock on the source before its snapshot, as `r` rows with
   ordinal 0. A batch is bounded so that one transaction's staged rows stay
   within the limit the first slice measures; the tree has no setting for
   it today.
4. Write one `e` row. Until a consumer sees it, the mirror is incomplete.

The consumer's rule:

> First, a `t` row removes every `r`, `c`, `u` and `d` row with a smaller
> ordinal. Then, for a key with change rows (`c`, `u` or `d`), take the
> transaction that holds the key's largest ordinal: the key's state is that
> transaction's `c` or `u` row for the key whose `_version` is no row's
> `_replaces` in that transaction, and absence if there is none. A key with
> no change row has the state of its `r` row. Before the `e` row, absence
> of a key means nothing.

A change committed after step 2 is in the stream as its own row and may also
be reflected in a batch; the rule prefers the change row, which holds the
same state or a newer one. That holds whichever snapshot a batch reads, which
is why the copy needs no single snapshot.

Enrolling a table again creates a new change table. Reusing the old one
would let its old change rows outrank the new `r` rows.

### What the mirror does not do

- **Order across keys, and commit order.** Above.
- **Schema changes.** A column added to the source is not added to the change
  table, and the trigger then fails the source statement: a change that
  cannot be recorded must not commit. Evolving a mirror waits for managed
  schema evolution in train R4.
- **Values the managed encoder refuses.** `NaN` and infinite floats,
  non-finite `numeric`, infinite dates and timestamps, and a row over the
  staged row limit. The trigger checks the row when it fires, so the source
  statement fails, not the commit.
- **A bulk write over what one transaction can stage.** A staged write
  holds its rows in memory until pre-commit, so a source statement that
  changes more rows than that fails. The first slice measures the limit.
- **A write after a rewrite in one transaction.** The statement fails, as
  under the argument for the last state of a key.
- **Two-phase commit.** A transaction that holds managed writes cannot be
  prepared (`tableam.c`), so after enrollment no transaction that writes the
  source can be.
- **Failover without loss.** After a failover to a standby that lacks some
  commits, rows already published have no source row and the sequence can
  issue their ordinals again. The mirror must be enrolled again after an
  unclean failover.
- **Rows written, or a table truncated, while a trigger is disabled, and
  large objects.**
- **`lakehouse.migrate_table` and the logical-replication decision**, which
  the roadmap also places in train R3. This proposal covers neither.

### Where this departs from the brief above

These become dated notes on the sentences concerned if the owner confirms the
recommendation; until then the brief stands as written.
*(Superseded 2026-12-24: the owner confirmed. The dated notes on the brief's sentences and
on the module index are owed and not yet written; until they are, this
section governs where the two differ.)*

| The brief says | This proposal |
|---|---|
| "The candidate can proceed independently of the fork or TableAM"; "Choose the runtime and repository only after the first pilot evidence" | Needs managed tables in the source database, in this repository |
| Item 1: keep "schema version"; "Define what the checkpoint protects across restarts and failover" | No schema version column, because a mirror has one schema; no checkpoint, because nothing is consumed from a position; failover as above |
| Item 2: "Keep transaction boundaries and order per source stream" | Transaction identity and the last state of each key only |
| Item 3: "Do not compete with PostgreSQL heap DML for correctness or redefine source transaction acknowledgment" | A source statement or commit fails for the mirror's reasons: a schema change, a refused value, a prepare, a bulk write over the staging limit, a rewrite after a write |
| Test package: a slot's consistent point, reconnect | Not applicable without a slot; the other cases stay, schema changes included |
| Test package: "Compare with customer CDC and a qualified alternative"; "Launch this lane after pilot demand and source-correctness evidence" | The first slice compares with no mirror only, and starts when the prerequisites hold |
| The [module index](README.md) calls this a candidate connector and its checkpoint store | A trigger and a table |

### Prerequisites

- Train R2 passed, with managed tables on stock PostgreSQL 19, an age bound
  on publication and a publication status view. None of the three exists
  today, and the R2 gate's load drill does not cover single-row transactions
  from a trigger or writers that do not own the table.
- A staged capture that an ordinary writer can commit, as under
  [Who writes the change row](#who-writes-the-change-row). Not in any train
  yet.

### First slice, when the prerequisites hold

1. `lakehouse.mirror_table(regclass)` and its inverse, the C trigger
   function, the change table, the batched copy.
2. Tests:
   - the cases of the test package above that need no slot: abort, duplicate
     delivery after a publisher restart, a schema change on the source, and
     each enrollment refusal;
   - the last state of a key: two sessions on one key at each isolation
     level; a second AFTER ROW trigger that modifies the row again; a
     self-referencing foreign key with a cascading action; one statement
     that updates two rows while a trigger updates the second; a BEFORE
     INSERT trigger that deletes the key's old row; a write, a `TRUNCATE`
     and a write in one transaction; a write after a rewrite in one
     transaction; a truncate and a write in a savepoint that rolls back,
     then a write; a truncate in a savepoint that rolls back, then a
     rewrite and a delete; a reader that never sees part of a transaction; a
     truncate applied by a subscription on the source;
   - enrollment with concurrent writers before and after each step, and a
     `TRUNCATE` between and after the steps;
   - a writer that is not a superuser and does not own the change table;
   - a current-state query whose rows equal the source table's after a mixed
     workload, read from the Iceberg table with PyIceberg.
3. Measurements, at most three samples per arm: transactions per second of a
   write workload on the source with and without the mirror, and the largest
   statement one transaction can stage. The first decides whether a decoding
   source is built next; the second sets the batch size and the documented
   limit on a bulk write.
