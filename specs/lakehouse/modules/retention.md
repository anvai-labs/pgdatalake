# Retained object leases for a managed cut

**Owner** Module 03 owns the hold and the two refusals. Module 01 owns the
provider proof. Module 08 makes expiry and compaction respect the hold.
Module 04 must not publish a snapshot that starts referencing an object a
removal is deleting.

**Status** contract only, behind the code.

| Piece | Today |
|---|---|
| The hold | Not taken. `install_managed_cut` selects a pin and opens objects under no advisory lock. |
| `LD000` / `LD001` | Not registered in `errcodes.txt`. |
| Absent and version-mismatch read outcomes | Absent from `PgDatalakeReadStatus`. A missing object collapses into `ReadUnavailable`. |
| What a missing object raises | Path-dependent. `0A000` from managed cut install (`managed_read_status_error`), `08000` from the FDW bound-scan path (`fdw.c`), `58030` when a managed scan opens a task whose file is gone. |
| A profile flag for version proof | No binding-record column and no profile source. Enrollment hardcodes `s3://`. |
| An "unleased" receipt field | Does not exist. |
| The publication key | The legacy staged publisher takes `pg_advisory_xact_lock(relid)` (`publisher.c`). The bound publisher, the FDW direct writer and compaction take no lock. |

A managed cut selects an Iceberg pin and reads published base objects beside
locally held overlay payloads. The overlay is protected by the ledger. The
base is not: an external expiry or compaction job can remove a file between
the cut's selection and its last fetch.

The contract covers the managed cut. An FDW pinned read selects a pin the
same way and has the same exposure; extending the hold to it is a separate
slice, and until then an expired pin surfaces as the path-dependent error in
Status.

## Why a lease row cannot be the hold

A row written inside the read transaction is invisible to a concurrent
maintenance job until that transaction commits, and a release on `EndScan`
deletes it before it commits. An ordinary `SELECT` inserts and deletes the
row in one transaction, so no other transaction ever sees it. A held cursor
makes it visible only after its first fetches. The codebase already records
this constraint for publication: "a SQL function cannot commit mid-call"
(`publisher.c`, `publication.rs`).

## The hold

The hold is a **shared transaction-level advisory lock keyed by
`(table_uuid, pin)`** — one lock per installed cut, not one per object. A
cut over ten thousand files takes one lock.

Shared, because two sessions reading one pin must not serialize each other;
maintenance takes the same key exclusively. Transaction-level, because a
scan reads its objects inside one transaction: a cursor without `HOLD` keeps
its executor and its snapshot across fetches, and a cursor `WITH HOLD`
persists its tuplestore and ends its executor at commit, after which no
object is read again. The lock is released by the server at transaction end,
needs no `EndScan` hook, and cannot leak past the transaction that took it. A
crashed backend releases it with the transaction. A `ROLLBACK TO SAVEPOINT`
does not release it: transaction-level locks are released at the top
transaction's end, so a cut established before a rolled-back savepoint
over-holds until commit and never under-holds. A cursor closed before its
transaction ends over-holds the same way.

Only the leader takes it. A parallel worker runs in its own backend, and a
lock it takes is released when that worker exits, while the leader still
reads. This is vacuous today, because a capture-bound managed scan refuses
to start inside a parallel statement (`tableam.c`), and it becomes binding
the day that refusal is lifted.

`retention_key(table_uuid, pin)` is the first 64 bits, big-endian, of
`SHA-256(0x01 || table_uuid || pin_be64)`, with `table_uuid` the 16-byte
Iceberg table UUID from the binding record and `pin` the signed 64-bit
snapshot ID. `publication_key(table_uuid)` uses the domain byte `0x02` and
no pin. Both are used through the single-`bigint` advisory-lock functions.

Two distinct pins can collide; so can a retention key and a publication key.
A collision makes maintenance refuse or wait, never lets it delete a held
object, and makes two cuts share a key they would not otherwise share, which
is harmless because both hold it shared. Collisions are fail-safe and are
recorded as an accepted risk. The object list is observability, never the
lock key.

Acquire immediately after pin selection and before the first manifest,
manifest-list, delete, deletion-vector or data open. Whatever precedes
selection is covered by the catalog observation proof, not by this hold.

A cut that collides with a removal waits for it, bounded by `lock_timeout`
and `statement_timeout`; it does not fail fast, because a refusal would be
indistinguishable from a lost object.

## The selected-pin invariant

Two rules, one for each side:

- A cut holds its selected pin from selection to the end of its transaction.
- A removal takes the exclusive key of every snapshot it removes before it
  commits the removal, and deletes only objects that no remaining snapshot
  references.

The second rule is what protects the cut's own pin. A removal that skipped
the pin a reader holds could delete the reader's objects while the shared
lock is held, which is the failure this contract exists to prevent. The
acceptance below expires a cut's own pin while its transaction is open and
requires the removal to leave that snapshot and its objects in place.

One window remains. A removal can complete between a reader's catalog
observation and its lock acquisition, so the reader acquires the key of a
pin whose objects are already gone. It then observes absence and reports
`retention_lost`, which is fail-safe: no row is emitted from a missing
object. The window cannot be closed without holding the key before the pin
is known. A deployment that wants to tell this case from a premature
deletion can take one more catalog observation after acquisition; the
contract does not require it.

## Proof and loss

| Concern | Mechanism | Failure |
|---|---|---|
| Hold | Shared transaction advisory lock on `(table_uuid, pin)`, acquired after pin selection | A maintenance conflict refuses the removal; it never deletes under a holder |
| Proof | Provider precondition on the object's version at open | `retention_unproved` when a cut that must prove versions opens an object without a proof |
| Loss | A positive observation of absence or version mismatch during a read | `retention_lost`, before any further row |

The read ABI must be able to say it. `PgDatalakeReadStatus` gains an absent
member and a version-mismatch member; an object-storage 404 and a failed
version precondition map to them, while a catalog 404 stays
`ReadCatalogNotFound`. Both map to `LD001`. Today a missing required object
collapses into `ReadUnavailable`, and what that raises depends on the path
(see Status).

## Refusals

Both raise before any row of the affected fetch. Neither is retryable as the
same cut: a new statement selects a pin again and takes a new hold, and it
may succeed.

| Condition | SQLSTATE | When |
|---|---|---|
| `retention_unproved` | `LD000` | A cut that must prove versions opens an object without a proof |
| `retention_lost` | `LD001` | A required object is absent, its version differs, or its proof failed |

An unknown object state is `08000`. A permission failure is `42501`. If an
implementation writes a lease row for observability and cannot, that is
`55000`, never a retention error. Only a positive observation of absence,
mismatch or failed proof is a retention error, so a maintenance job cannot
mistake an outage for permission to delete.

Which profiles must prove a version is a property of the storage profile,
not of the SQL statement. No binding-record column carries it today and no
profile source defines it; until one does, no profile requires the proof and
`retention_unproved` is not raised.

## Objects covered

A cut reads more than data files. Every object it opens after selection is
held and proved:

| `object_kind` | Read by |
|---|---|
| `data` | The scan's tasks |
| `pos_delete` | Delete application |
| `eq_delete` | Delete application |
| `dv` | Deletion-vector reads |
| `manifest` | Planning and pruning |

The hold is keyed by the pin, so an object's kind does not change its key.
What the proof covers is every object the cut opens after selection,
whichever kind it is.

## Maintenance

Maintenance does not read `pg_locks` to decide a deletion: a lock read is not
a hold, and a cut can acquire between the read and the delete. It takes keys
instead.

A removal for table `T` runs as one unit:

1. Take `publication_key(T)` exclusively, so no snapshot can be committed,
   or start referencing an object, while the removal runs.
2. Read the table metadata at its current pointer, once. Walk the `snapshots`
   array; for each snapshot read its manifest list; for each manifest list
   read every manifest it references. The objects are the data paths, the
   `pos_delete` and `eq_delete` paths, the deletion-vector references that
   manifest entries carry, and the manifest and manifest-list paths
   themselves.
3. Take `retention_key(T, pin)` exclusively with `pg_try_advisory_xact_lock`
   for every snapshot the job intends to remove. A snapshot whose key it
   cannot take stays in the retained set; the job neither removes it nor any
   object it references.
4. Recompute the retained set as every listed snapshot minus the ones locked,
   and delete only objects that no retained snapshot references.
5. Hold every key until both the metadata removal and the object deletions
   are done, in the transaction or session that performs them. Releasing
   between the two is the race this protocol closes.

An unreadable snapshot, manifest list or manifest refuses the whole removal.
Absence is never inferred from a failed read: a 404, a timeout and a parse
failure all stop the job, and an operator who wants the removal reruns it
against a readable catalog.

Iceberg snapshots share data files, manifests, delete files and deletion
vectors, so a per-pin key alone is not enough. The invariant is that an
object is removed only when no snapshot the catalog still lists references
it, and step 4 is where it is enforced.

The enumeration races publication. The legacy staged publisher serialises on
`pg_advisory_xact_lock(relid)`, which is not `publication_key`: `relid` is a
local OID, the binding's durable identity is `table_uuid`, and maintenance
enumerates by the latter. A publisher that locks one key and a removal that
locks the other do not exclude each other. Every path that commits a
snapshot must therefore hold `publication_key(T)` exclusively from before it
writes the first object the new snapshot will reference until the catalog
reply returns: the staged publisher, the bound publisher, the FDW direct
writer at `PRE_COMMIT`, and compaction.

The bound publisher needs a session-level lock. Its catalog POST runs
outside any transaction (`managed_send.c` asserts `!IsTransactionState()`),
so a transaction-level lock would be released before the POST. It takes the
key before it prepares a proposal, because prepare writes the immutable
objects the new snapshot will reference and a removal must not classify one
of them as unreferenced, and releases it after the send returns or errors.
An error path must release it, and a crashed backend releases it at exit.
Maintenance may use transaction-level locks, because its whole removal runs
inside one cancellable transaction.

A publisher that writes objects before it takes the key depends on the
orphan grace period for them, which is why the rule is stated from the first
referenced object rather than from the commit.

A maintenance role needs no grant on any lakehouse object: the hold is a
lock, not a row.

## Acceptance

**Red first.** Install a cut over at least two data files and require
exactly one lock on `retention_key(table_uuid, pin)` and none on any other
retention key. A second session reading the same pin must not block.

Delete one of those files from a job that does **not** take the key, and
require `retention_lost` before the next row. A deleter that takes the key
must refuse instead, and must remove nothing.

Add a second pin that shares a data file with the first. Expiring the second
pin must refuse while the first cut's transaction is open, and succeed after
it ends.

Expire the cut's own pin while its transaction is open. The removal must
leave that snapshot and its objects in place, and the cut must read on to
its last row.

Fill a `WITH HOLD` cursor, let its transaction commit, then expire its pin
and fetch to the end. Rows come from the tuplestore, no object is opened,
and no error is raised.

Hold the publication key and start a removal that would delete an object a
publisher is about to reference. The removal must wait or refuse, and the
published snapshot must be readable after both finish.

Break the enumeration: delete a manifest-list object, or make one
manifest unreadable. The removal must refuse and delete nothing.

Require a provider outage to surface `08000`, never a retention error, and a
profile that must prove a version to raise `LD000` when it opens an object
without a proof and `LD001` when the version changes under it.

Everything above is red today: no lock is taken, the enumeration does not
exist, and the two codes are unregistered.
