# Retained object leases for a managed cut

**Owner** Module 03 owns the hold and the two refusals. Module 01 owns the
provider proof. Module 08 makes expiry and compaction respect the hold.
Module 04 must not publish a replacement that invalidates a held base.
**Status** contract only, and behind the code. No hold is taken, no refusal
is raised, and `LD000`/`LD001` are not registered. The read ABI has no absent
member, so a missing object surfaces as `58030` today.

A managed cut selects an Iceberg pin and reads published base objects beside
locally held overlay payloads. The overlay is protected by the ledger. The
base is not: an external expiry or compaction job can remove a file between
the cut's selection and its last fetch.

## Why a lease row cannot be the hold

A row written inside the read transaction is invisible to a concurrent
maintenance job until that transaction commits, and a release on `EndScan`
deletes it before it commits. An ordinary `SELECT` inserts and deletes the
row in one transaction, so no other transaction ever sees it. A held cursor
makes it visible only after its first fetches. The codebase already records
this constraint for publication: "a SQL function cannot commit mid-call"
(`publisher.c`, `publication.rs`).

The hold is therefore a **shared transaction-level advisory lock keyed by
`(table_uuid, pin)`** — one lock per installed cut, not one per object. A
cut over ten thousand files takes one lock.

Shared, because two sessions reading one pin must not serialize each other;
maintenance takes the same key exclusively. Transaction-level, because a
scan reads its objects inside one transaction: a cursor without `HOLD` keeps
its executor and its snapshot across fetches, and a cursor `WITH HOLD`
persists its tuplestore and ends its executor at commit, after which no
object is read again. The lock is therefore released by the server at
transaction end, needs no `EndScan` hook, and cannot leak past the scan that
took it. A crashed backend releases it with the transaction.

The key is a 64-bit hash of `table_uuid|pin`. Two distinct pins can collide;
a collision makes maintenance refuse or wait, never lets it delete a held
object, so it is fail-safe and is recorded as an accepted risk. The object
list is observability, never the lock key.

Acquire immediately after pin selection and before the first manifest,
manifest-list, delete, deletion-vector or data open. The metadata GET and
the planning that precede selection are covered by the catalog observation
proof, not by this hold.

The pin is therefore retained from lock acquisition, not from selection. A
deleter that wins the key in that window causes the cut to report
`retention_lost` rather than read a missing object. That is fail-safe, and
it is the honest statement: the window exists and cannot be closed without
holding the key before the pin is known.

The lease row, if written, is observability: it names what is held and for
how long, and it must never be read as the hold itself.

## Hold and proof

| Concern | Mechanism | Failure |
|---|---|---|
| Hold | Shared transaction advisory lock on `(table_uuid, pin)`, acquired after pin selection | A maintenance conflict refuses the removal; it never deletes under a holder |
| Proof | Provider precondition on the object's version at open | `retention_unproved` at install when the profile requires a version and none was supplied |
| Loss | A positive observation of absence or version mismatch during a read | `retention_lost`, before any further row |

The read ABI must be able to say it. `PgDatalakeReadStatus` gains an absent
member and a version-mismatch member; object-storage 404 and a failed
version precondition map to them, while a catalog 404 stays a catalog
condition. Both map to `LD001`. Today a missing required object collapses
into `ReadUnavailable` and surfaces as `58030`, which the acceptance below
must replace.

## Refusals

Both raise before any row of the affected fetch. Neither is retryable by
resubmitting the same statement.

| Condition | SQLSTATE | When |
|---|---|---|
| `retention_unproved` | `LD000` | A profile with `requires_object_version` installs a cut without a version |
| `retention_lost` | `LD001` | A held object is missing, its version differs, or its proof failed |

An unknown object state is `08000`. A permission failure is `42501`. A lease
row that cannot be written is `55000`, never a retention error. Only a
positive observation of absence, mismatch or failed proof is a retention
error, so a maintenance job cannot mistake an outage for permission to
delete.

`requires_object_version` is a per-profile boolean on the binding record. The
S3, Azure and GCS profiles set it. The local and loopback profiles clear it
and every receipt they produce says the base was unleased.

## Objects covered

A cut reads more than data files. Every object it opens is held and proved:

| `object_kind` | Read by |
|---|---|
| `data` | The scan's tasks |
| `pos_delete` | Delete application |
| `eq_delete` | Delete application |
| `dv` | Deletion-vector reads |
| `manifest` | Planning and pruning |

A hold set that omits a kind is incomplete and must refuse at install rather
than run unprotected.

## Lifecycle

Acquire the shared lock immediately after pin selection and before the first
object open of the cut. The server releases it at transaction end, so no
release hook exists to forget. Two scans in one transaction each acquire
once and the transaction releases both; two sessions reading one pin hold it
together and do not serialize.

Maintenance does not read `pg_locks` to decide a deletion: a lock read is not
a hold, and a cut can acquire between the read and the delete. Instead it
enumerates every retained pin that references the object and takes each key
exclusively with `pg_try_advisory_xact_lock`. Any conflict refuses the whole
removal. A maintenance role needs no grant on any lakehouse object: the hold
is a lock, not a row.

Iceberg snapshots share data files, manifests, delete files and deletion
vectors, so a per-pin key alone is not enough. The invariant is that an
object is removed only when no pin the catalog still lists references it.

The list comes from the table metadata's `snapshots` array and each
snapshot's manifest list, read under one consistent catalog observation. A
"retained pin" is any snapshot the catalog lists, including older pins a cut
may select. Maintenance needs no grant on any lakehouse object for this; it
reads the catalog and the object store, which it already does.

That enumeration races publication: the publisher serialises on a per-table
advisory lock, not on the retention key, so a new snapshot can reference the
object between the enumeration and the delete. Maintenance therefore takes
the publisher's per-table advisory lock for the whole enumerate, try-lock and
delete, and re-reads the metadata after locking; if the head moved it aborts
and retries.

## Acceptance

**Red first.** Install a cut over at least two data files and require exactly
one advisory lock, on the computed `(table_uuid, pin)` key. A second session
reading the same pin must not block.

Delete one of those files from a job that does **not** take the key, and
require `retention_lost` before the next row. A deleter that takes the key
must refuse instead, and must remove nothing.

Add a second pin that shares a data file with the first. Expiring the second
pin must refuse while the first cut's transaction is open, and succeed after
it ends.

Require a provider outage to surface `08000`, never a retention error, and a
profile with `requires_object_version` set to refuse at install without a
version.

`requires_object_version` does not exist yet: the binding record has no
profile column and enrollment hardcodes `s3://`, so only the S3 profile can
enroll today. Adding the column, threading it through enrollment and defining
the profile source is part of the first implementation slice, and until it
lands this contract makes no per-profile claim.

The receipt contract has no "unleased" field. Either it gains one or the
claim is dropped; this contract does not assert a field that does not exist.
