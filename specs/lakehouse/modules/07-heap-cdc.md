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

*(Design only. No code exists for this module, and under the
[release trains](../12-roadmap.md#release-trains) none starts before train R2
passes its gate; this is the design that train R3 asks for. This section chooses the source mechanism that item 1 above
leaves open, and says what the first slice must prove.)*

### The choice: a trigger outbox into a staged managed table

A mirrored heap table gets row triggers. Each trigger inserts one change row
into a **change table**: a managed table in staged write mode that the
publisher already drains. The change commits or rolls back with the source
transaction, and from there it is an ordinary staged append.

| Question | Trigger outbox (chosen) | Logical decoding |
|---|---|---|
| New moving parts | A generated trigger function per mirrored table | A replication slot per mirror, a decoding worker, a checkpoint store |
| How a change reaches the ledger exactly once | It is written by the source transaction itself | The worker must store its confirmed position in the same local transaction as the rows it writes, and advance the slot only afterwards |
| What an idle or failed consumer costs | Unpublished segments, which the publication status already reports | Retained WAL, until the disk fills or the slot is dropped |
| Server settings | None | `wal_level = logical`, which needs a restart, and slot limits |
| Cost on the source | A second row written per changed row, in the same transaction | Close to none on the writing transaction |
| Changes it cannot see | Writes that skip triggers: `session_replication_role = replica`, a disabled trigger | None, for a table in the publication |

The outbox is chosen because it adds no component the R2 gate has not
already qualified, and because its failure mode is visible backlog, not
retained WAL. Its cost is on the write path of the mirrored table. That cost
is the number to measure first (see the first slice), and it is what would
reverse this choice: the event format below is the contract, so a decoding
source can replace the triggers later without changing the change table, the
publisher or a consumer.

### The change table

One change table per mirrored table, created by the enrollment function, with
the source's columns plus these:

| Column | Content |
|---|---|
| `_op` | `r` for a row read by the initial copy, `c` insert, `u` update, `d` delete, `t` truncate |
| `_ordinal` | A value from one sequence per mirror, drawn when the trigger fires |
| `_xid` | The source transaction, as `xid8` |
| `_changed_at` | The source transaction's start time |

An update writes the new row and a delete writes the old row. The source
table must have a primary key: the key columns identify the row in both
images, and an update that changes the key is written as a delete of the old
key followed by an insert of the new one. A table without a primary key is
refused at enrollment, before any change can be missed.

### What the stream promises

- **Every committed change once, and no uncommitted change.** The change row
  is part of the source transaction.
- **Per-key order by `_ordinal`.** Two transactions that change the same key
  are serialized by its row lock or by the primary key's index, and an AFTER
  ROW trigger fires after that wait, so the later writer draws the larger
  ordinal. Within one transaction the ordinal follows execution order.
- **Transaction identity.** Rows of one transaction share `_xid`.
- **Not promised: one commit order across keys.** Ordinals are drawn before
  commit, so a transaction with a smaller ordinal can commit, and be
  published, after one with a larger. A consumer that needs a total commit
  order needs a different source; this is the second reason the event format
  is kept independent of the trigger.

A current-state view applies the rule under
[Enrollment and the initial copy](#enrollment-and-the-initial-copy), with `d`
read as absence. That projection is a consumer's query in the first slice,
not a second table this module maintains.

### Enrollment and the initial copy

1. In one short transaction: lock the source table against writes, create the
   change table and the triggers, and commit. From that commit every change
   is captured.
2. In a second transaction with one snapshot: record that snapshot, then copy
   the table's rows into the change table as `r` rows.

The copy's rows take their ordinals from a block reserved in step 1, below
every ordinal a trigger can draw. A consumer's rule follows:

> The state of a key is its change row (`c`, `u` or `d`) with the largest
> ordinal if it has one, and otherwise its `r` row. A `t` row removes every
> row with a smaller ordinal.

A change committed between the two steps is in the stream as its own row and
is also reflected in the copy; the rule prefers the change row, which holds
the same state or a newer one. No write is in flight across step 1, because
the lock it takes waits for every transaction that has written the table.

The first slice must test this rule against concurrent writers on both sides
of each step; it is the part of the design most likely to be wrong.

### What the mirror does not do

- **Schema changes.** A column added to the source is not added to the change
  table. The trigger then fails the source statement, by design: a change
  that cannot be recorded must not commit. Evolving a mirror waits for
  managed schema evolution in train R4.
- **Truncate of a parent, inheritance and partitions.** Enrollment accepts a
  plain table only.
- **Large objects, and writes that bypass triggers.** Stated in the
  enrollment function's documentation and refused where they can be detected.

### What it needs from train R2

- Managed tables on stock PostgreSQL 19, so a mirror needs no fork.
- An age bound on publication and a status view over the
  [staged publisher](04-staged-publisher.md), which become the mirror's lag
  and backlog report without new code. Neither exists yet.
- A bound on what one transaction can stage. Today a staged write holds its
  rows in memory until pre-commit; a statement that updates every row of a
  large mirrored table would stage as many change rows. The first slice
  measures this and either bounds it or documents the limit.

### First slice, when R2 has passed

1. `lakehouse.mirror_table(regclass)` and its inverse, the trigger function,
   the change table, the initial copy.
2. Tests: the acceptance cases of the test package above that do not need a
   slot (abort, duplicate delivery after a publisher restart, an unsupported
   table refused before data loss), the concurrent enrollment case, and a
   current-state query whose rows equal the source table's after a mixed
   workload, read from the Iceberg table with PyIceberg.
3. One measurement, at most three samples per arm: transactions per second
   of a write workload on the source with and without the mirror. The result
   decides whether a decoding source is built.
