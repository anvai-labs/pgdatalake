# Retained object leases for a managed cut

**Owner** Module 03 owns the hold and the two refusals. Module 01 owns the
provider proof. Module 08 makes expiry and compaction respect the hold.
Module 04 must not publish a replacement that invalidates a held base.
**Status** contract only. No hold is taken and no refusal is raised at this
revision; the record table that exists is bookkeeping and protects nothing.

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

The hold is therefore a **session-level advisory lock keyed by
`(table_uuid, pin)`** — one lock per installed cut, not one per object. A
cut over ten thousand files takes one lock. Locks are visible to other
sessions immediately, survive the transaction boundaries a cursor crosses,
and are released by the server when the session ends, so a crashed backend
leaves no hold behind and no reaper is needed.

The key is a 64-bit hash of `table_uuid|pin`. Two distinct pins can collide;
a collision only makes maintenance wait longer, never lets it delete a held
object, so it is fail-safe and is recorded as an accepted risk. The object
list is observability, never the lock key.

The lease row, if written, is observability: it names what is held and for
how long, and it must never be read as the hold itself.

## Hold and proof

| Concern | Mechanism | Failure |
|---|---|---|
| Hold | Session advisory lock on `(table_uuid, pin)`, acquired at cut install, released at `EndScan` | A lock conflict is `55P03` and is retried, never ignored |
| Proof | Provider precondition on the object's version at open | `retention_unproved` at install when the profile requires a version and none was supplied |
| Loss | A positive observation of absence or version mismatch during a read | `retention_lost`, before any further row |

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

Acquire the hold at cut install, after admission and scope preflight and
before the first row. Release it in the scan's cleanup callback, which the
executor runs on `EndScan` and on the error path, so a scan that fails
before its first row still releases. Session locks are re-entrant within a
session: two scans of one table each acquire once and release once, so their
holds are balanced and neither releases the other's. A rescan reuses the
installed cut and acquires nothing new.

Maintenance takes the same key exclusively before removing any object of that
pin, or reads `pg_locks` for a holder. A maintenance role needs `GRANT
SELECT ON pg_locks` and nothing else, because the hold is a lock and not a
table row.

## Acceptance

**Red first.** Install a cut over one data file `F` and require one hold on
`F` visible from a second session. Delete `F` mid-scan and require
`retention_lost` before the next row. Require a second scan of the same table
to hold its own set and to lose nothing when the first ends. Require
`EndScan` and an injected error to release every hold. Require a maintenance
job to see the hold and refuse. Require a profile with
`requires_object_version` set to refuse at install without a version, and a
provider outage to surface `08000`, never a retention error.

The local fixture clears `requires_object_version`, so its receipts say
unleased. That is a property of the profile, not a pass for retention.
