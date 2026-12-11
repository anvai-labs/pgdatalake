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
| A conditional open | `get_bytes_with_meta` can bind a whole-object GET to an ETag, and `validate` binds a one-byte range probe to one; a ranged data read carries no version proof, and no profile requires one. |
| What a missing object raises | Path-dependent. `0A000` from the observe step of managed cut install (`managed_read_status_error`), `55000` from its selection and exact-plan steps (`tableam.c`), `08000` from FDW scan start (`fdw.c`) and from FDW statistics planning (`fdw_stats.c`), `58030` from a managed scan's task open (`tableam.c`) and from an FDW scan's task open (`fdw_exec.c`), and `22000` from a row read after the task is open or from a foreign table's ANALYZE (`tableam.c`, `fdw_exec.c`, `fdw_analyze.c`). |
| A profile flag for version proof | No binding-record column and no profile source. Enrollment hardcodes `s3://`. |
| An "unleased" receipt field | Does not exist. |
| The publication key | The legacy staged publisher takes `pg_advisory_xact_lock(relid)` (`publisher.c`). No path takes `publication_key`: the bound publisher and the FDW direct writer take no publication-key lock, and compaction is not implemented. |

A managed cut selects an Iceberg pin and reads published base objects beside
locally held overlay payloads. The overlay is protected by the ledger. The
base is not: an external expiry or compaction job can remove a file between
the cut's selection and its last fetch.

The contract covers the capture-bound managed cut. The plain managed base
read — a session-backed managed table with no capture binding, not a staged
one, which installs at its first fetch — opens its session and plan at scan
begin and its data objects per task through the last fetch (`tableam.c`),
is parallel-capable, and has the same exposure; it is a separate slice, and
the leader-only rule below does not protect it. The staged managed read,
which installs at its first fetch and reads `base_snapshot_id` — a pin that
can lag `main` — is exposed too (`tableam.c`, `install_staged_read`). An FDW
read, pinned or
unpinned, has the same exposure: a pinned one names its snapshot explicitly
(`snapshot_id` or `FOR ... AS OF`), and an unpinned one resolves the current
snapshot at executor start. Both are separate slices.

## Why a lease row cannot be the hold

A row written inside the read transaction is invisible to a concurrent
maintenance job until that transaction commits, and a release on `EndScan`
deletes it before it commits. An ordinary `SELECT` inserts and deletes the
row in one transaction, so no other transaction ever sees it. A held cursor
is worse: its executor ends at commit, so an `EndScan` release deletes the
row before the transaction that would make it visible commits. The codebase
already records this constraint for publication: "a SQL function cannot
commit mid-call" (`publisher.c`, `publication.rs`).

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
crashed backend releases it with the transaction. A lock acquired inside a
subtransaction is released when that subtransaction aborts, and the scan does
not abort with it: a `FETCH` inside a savepoint or a PL/pgSQL `EXCEPTION`
block installs the cut in the subtransaction, and the portal survives the
rollback. The hold must therefore be owned by the top transaction. A cut
installs at first fetch, which can run inside a subtransaction, so the
implementation acquires the key with the top transaction's resource owner,
not the current subtransaction's. `pg_advisory_xact_lock_shared` registers in
`CurrentResourceOwner`, so the implementation calls `LockAcquire` under
`TopTransactionResourceOwner` instead. Re-taking on each fetch is not enough:
after `ROLLBACK TO SAVEPOINT` the scan runs with no lock until its next
fetch, and a removal can win in that gap. The acceptance below has a red
case for it. A cut established before a savepoint keeps its lock: the parent
owns it, and `ROLLBACK TO SAVEPOINT` releases only what the subtransaction
acquired.

Only the leader takes it. A parallel worker runs in its own backend, and a
lock it takes is released when that worker exits, while the leader still
reads. This is vacuous today for the capture-bound cut, because a
capture-bound managed scan refuses to start inside a parallel statement
(`tableam.c`). It binds any parallel managed read the hold is later extended
to, and it must be taken before workers start.

Advisory locks are local to a database: the lock tag carries `MyDatabaseId`
(`lockfuncs.c`), so the effective key is `(database, table_uuid, pin)`. The
removal job and the cuts it must exclude run in the same database; a removal
in another database takes a different lock and excludes nothing.

`retention_key(table_uuid, pin)` is the first 64 bits, big-endian, of
`SHA-256(0x01 || table_uuid || pin_be64)`, with `table_uuid` the 16-byte
Iceberg table UUID from the binding record and `pin` the signed 64-bit
snapshot ID. `publication_key(table_uuid)` uses the domain byte `0x02` and
no pin. Both are used through the single-`bigint` advisory-lock functions.

Two distinct pins can collide; so can a retention key, a publication key and
the legacy staged publisher's `pg_advisory_xact_lock(relid)`, which is a
third key in the same single-`bigint` space. A collision makes maintenance
refuse or wait, never lets it delete a held object, and makes two cuts share
a key they would not otherwise share, which is harmless because both hold it
shared. A collision with the relid key can block a publish or a removal; that
is a liveness cost, not a safety one. Collisions are fail-safe and are
recorded as an accepted risk. The object list is observability, never the
lock key.

Acquire immediately after pin selection and before the first open after it.
Selection can be preceded by two reads outside the hold: the observe step
opens the metadata object and raises `0A000` if it is missing — that 404 is a
failed observation, not a lost object; today it is `ReadUnavailable`, and the
first slice must keep it out of `LD001` — and, when the
cut has a pending head, the pending-head proof
(`pg_datalake_managed_read_prove_pending`) opens the pending head's manifest
list. A proof that returns unknown does not raise: the candidate is skipped
and the cut falls back to a compatible parent; if no parent is compatible,
selection raises `55000` before any row. A proof that fails its ancestry
check raises `55000` for a scope mismatch or an unavailable ancestry, and
`0A000` for an invalid proof or an exceeded limit; its manifest-read errors
are caught and return unknown. No compatible pin is a selection failure,
which raises `55000`. If the pending head is
the selected pin, its manifest list was already opened by the proof. The
exposure is a refused cut, a fallback cut or a proof read outside the hold,
never a wrong row. Protecting the proof read would mean locking the pending
head's pin before proving it, which is a separate change.

A cut that collides with a removal waits for it, bounded by `lock_timeout`
and `statement_timeout`; it does not fail fast, because a refusal would be
indistinguishable from a lost object. The wait is unbounded when both are
zero, the default, so a removal must not hold `publication_key` across a long
step 6; a deployment that needs a bound sets `lock_timeout`. `lock_timeout`
raises the lock manager's `55P03`; `statement_timeout` raises `57014`. Both
are retryable and neither is a retention error.

## The selected-pin invariant

Two rules, one for each side:

- A cut holds its selected pin from acquisition to the end of its
  transaction.
- A removal takes the exclusive key of every snapshot it removes before it
  commits the removal, and deletes only objects that no remaining snapshot
  references.

A third rule sits beside them: a removal never expires the current
enrollment anchor or a pin the certified chain names. The anchor is pinned by
the enrollment, and the chain's pins stay while any binding can still select
them; expiring either makes every later cut fail certification
(`AncestryUnavailable`, `55000`).

A cut selects only from the certified chain, so the third rule alone keeps a
removal off every pin a cut can hold while the chain is intact. The lock is
the backstop for a pin that leaves the chain: a re-enrollment moves the
anchor, and the old anchor becomes expirable while a cut still holds it.
There the second rule is what refuses the removal, and the acceptance below
uses that case, because expiring a chain pin is refused by the third rule
with no hold and proves nothing.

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
| Hold | Shared transaction advisory lock on `(table_uuid, pin)`, acquired after pin selection | A conflict refuses that snapshot and its objects; the rest of the removal may proceed |
| Proof | Provider precondition on the object's version at open | `retention_unproved` when a cut that must prove versions opens an object without a proof |
| Loss | A positive observation of absence, a version mismatch, or a definitive refusal of the version precondition | `retention_lost`, before any further row |

The read ABI must be able to say it. `PgDatalakeReadStatus` gains an absent
member and a version-mismatch member, appended so the existing C
discriminants stay stable; an object-storage 404 and a refused version
precondition map to them, while a catalog 404 stays `ReadCatalogNotFound`.
Both map to `LD001`. The observe step's metadata-object 404 is the exception:
it is an observation failure, not a lost object, and must never become
`LD001`. The ABI needs a distinct observation-failed outcome for it: today it
shares `ReadUnavailable` with an absent held object, and the C mapping is by
status alone, so one status cannot keep the observe 404 out of `LD001` while
an absent data object is in it. Today a missing required object
collapses into `ReadUnavailable`, and what that raises depends on the path
(see Status).

## Refusals

Both raise before the next row: a non-cursor `SELECT` may already have
streamed earlier rows, and the refusal stops the scan there. Neither is
retryable as the same cut: a new statement selects a pin again and takes a
new hold, and it may succeed.

| Condition | SQLSTATE | When |
|---|---|---|
| `retention_unproved` | `LD000` | A cut that must prove versions opens an object without a proof |
| `retention_lost` | `LD001` | A required object is absent, its version differs, or the provider definitively refused the version precondition |

An unknown object state must surface `08000`. A permission failure must
surface `42501`: today the scoped FDW scan start does, the unscoped FDW
attachment raises `08000`, the scan's task open raises `58030`, a row read
after the task is open raises `22000`, ANALYZE of a foreign table raises
`22000` while a managed table's raises `58030`, and the managed cut raises
`0A000` at observe and `55000` at exact-plan, all of which the first slice
must fix. A permission failure during the pending-head proof is different:
the proof catches it and returns unknown, so the cut falls back instead of
raising `42501`. The first slice leaves that fallback alone; only data reads
must surface `42501`. A version-precondition proof that fails from an outage, a
timeout or a permission error is `08000` or `42501`, never `LD001`; only the
provider's own refusal of the precondition is a retention error. If an
implementation writes a lease row for observability and cannot, that is
`55000`, never a retention error. Only a positive
observation of absence, mismatch or refused precondition is a
`retention_lost` error — `retention_unproved` is the other one — so a
maintenance job cannot mistake an outage for permission to delete.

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
| `manifest_list` | Planning and pruning |
| `manifest` | Planning and pruning |

The `object_kind` names are this contract's vocabulary; the tree has no such
enum today. The hold is keyed by the pin, so an object's kind does not change
its key. What the proof covers is every object the cut opens after selection,
whichever kind it is.

## Maintenance

Maintenance does not read `pg_locks` to decide a deletion: a lock read is not
a hold, and a cut can acquire between the read and the delete. It takes keys
instead, always in the same order: the publication key first, then the
per-pin keys.

A removal for table `T` runs as one unit:

1. Resolve the table UUID from the catalog and take `publication_key(T)`
   exclusively, so no path that can resurrect an enumerated object commits
   while the removal runs. The job is invoked for a table it can name; the
   UUID is what the key needs, and a job that cannot resolve it stops here,
   before enumerating anything.
2. Read the table metadata at its current pointer, once, and require its
   `table-uuid` to equal the UUID resolved in step 1. A mismatch means the
   table was replaced under the name between the two steps; the job stops
   before enumerating anything. Walk the `snapshots` array; for each
   snapshot read its manifest list; for each manifest list read every
   manifest it references. The objects are the data paths, the `pos_delete`
   and `eq_delete` paths, the deletion-vector references that manifest
   entries carry, and the manifest and manifest-list paths themselves. Every
   path must lie under the table's location; a path outside it refuses the
   whole removal.
3. Exclude the current ref, every branch head and every tagged snapshot
   (`08-maintenance`), the current enrollment anchor from the binding
   records, and every pin the certified chain names from the metadata in
   step 2; the job neither locks nor removes them.
   Take `retention_key(T, pin)` exclusively with
   `pg_try_advisory_xact_lock` for every remaining snapshot it intends to
   remove. A snapshot whose key it cannot take stays in the retained set; the
   job neither removes it nor any object it references.
4. Recompute the retained set as every listed snapshot minus the ones whose
   keys the job took, tracked by snapshot identity rather than key value so a
   hash collision with an excluded pin cannot drop it, and mark for deletion
   only objects that no retained snapshot references.
5. Commit the metadata removal first, asserting the resolved table UUID and
   the `main` ref's snapshot ID in the commit (`catalog/commit.rs`,
   `AssertTableUUID` and `AssertRefSnapshotId` on `main`), and that the
   branch and tag set it read in step 2 is unchanged, and that the anchor it
   read in step 3 is still current — an enrollment that moved it aborts the
   removal; a forced removal of a tagged snapshot also asserts that tag's
   ref. A table dropped and
   recreated under the same name between steps 2 and 5 fails that assertion
   and the job stops. An unknown commit outcome is not success: the job
   re-reads the table metadata to prove the removal committed before step 6,
   and an outcome it cannot prove aborts the removal with the objects
   untouched. A crash after the commit leaves
   unreferenced objects, which a later orphan pass reclaims; nothing is lost.
6. Delete the marked objects second, holding every key until the deletions
   are done. A crash between 5 and 6 leaves orphans, never a listed snapshot
   over missing files.

The maintenance transaction that owns the keys spans steps 1–6. Step 5 is
the catalog commit; it does not end the lock-owning transaction, and the keys
release only after step 6.

An append that moves `main` between steps 2 and 5 fails the ref assertion and
aborts the removal. That is safe — the marked objects are untouched — and the
job retries from step 2. A removal that cannot make progress retries with
backoff and surfaces the conflict.

An unreadable snapshot, manifest list or manifest refuses the whole removal.
Absence is never inferred from a failed read: a 404, a timeout and a parse
failure all stop the job, and an operator who wants the removal reruns it
against a readable catalog.

Iceberg snapshots share data files, manifests, delete files and deletion
vectors, so a per-pin key alone is not enough. Within table `T`, the
invariant is that an object is removed only when no snapshot `T` still lists
references it, and step 4 is where it is enforced. A reference from another
table is outside this protocol: `add_files` and migrate must refuse a
cross-table reference. Taking the source table's key during the commit would
only serialize a concurrent removal; a later removal on the source still
enumerates its own snapshots and could delete the object, so the key is not a
sufficient answer. A path that takes more than one publication key takes them
in table-UUID order, so two opposite-direction paths cannot deadlock.

The enumeration races publication in one direction only. A removal deletes an
object that was referenced by a snapshot it removed and is referenced by no
retained snapshot; a prefix-listing orphan pass also deletes objects that no
snapshot references. An object created after the enumeration is not in the
removal's snapshot walk, so the removal never marks it, whatever later
references it; an append that commits before step 2 is enumerated and
retained, because its snapshot is not removed. What
can race is
a commit that references an object in the removal's set: an enumerated object
referenced again, or an unreferenced object an orphan pass is about to
delete.

`publication_key` is therefore held by a path whose snapshot can reference
an existing object the current ref does not retain: `add_files`, migrate,
restore, and any writer based on a snapshot other than the current ref,
which can reference its base's objects. A new object
is not such an object, which is why an append takes no key. Such a path
takes the key before it reads the objects it will reference, and re-reads the
metadata after it acquires the
key, refusing if the object is no longer retained, because a removal may have
committed while it waited. It holds the key until the commit outcome is known,
not merely until the reply returns: a lost reply can still land, and a late
commit over a deleted object is the failure this key exists to prevent. Its
source is the table's `table-uuid`, which the path resolves from the table it
commits to.

A prefix-listing orphan pass is a removal too: it takes `publication_key(T)`
for the whole pass, so a path about to reference an old unreferenced object
serializes with it. The grace period protects new objects; the key protects
old ones.

An advisory lock reaches only this stack's paths. An external engine that
commits a snapshot referencing a marked object — to a tag, a branch, or
without moving `main` — is not excluded by it, and step 5's assertion on
`main` does not see it. The guarantee is therefore conditional on no such
writer: a deployment that allows one needs a catalog-side assertion of the
full snapshot and ref set before step 6, or must accept the gap.

A path that commits from the current ref — the bound publisher, the legacy
staged publisher, the FDW direct writer and compaction — references only
objects the current ref retains or objects it just wrote, so it takes no
`publication_key` and is safe by that argument. Compaction's own per-table
lock (`08-maintenance`) is keyed by `relid` and is not `publication_key`; a
removal does not exclude compaction, so compaction re-reads the metadata
after its own lock and retries if a removal deleted an object it read. The
current-ref assertion is
what makes it true: every current-ref path asserts `AssertRefSnapshotId` at
commit — the bound publisher builds it in `catalog/commit.rs`, and the write
sessions assert the parent in `session.rs` — and the bound publisher's
prepare step also checks the writer pin against the loaded base
(`catalog/commit.rs`, `prepare_staged_append`). The criterion, not the path
name, is what a new path must be checked against. None of the key-taking
paths exists in the tree today; the obligation binds them when they land.

A maintenance role needs no grant on any lakehouse object: the hold is a
lock, not a row.

## Acceptance

**Red first.** Install a cut over at least two data files and require exactly
one lock on `retention_key(table_uuid, pin)` and none on any other retention
key. A second session reading the same pin must not block.

Declare a cursor, savepoint, fetch once, roll back to the savepoint, then
fetch again. The cut must still hold `retention_key`: the lock is owned by
the top transaction, not re-taken per fetch. Red today, because no lock is
taken at all.

Delete one of those files from a job that does **not** take the key, and
require `retention_lost` before the next row.

**Blocked.** A deleter that takes the key must refuse that snapshot and leave
its objects in place; it may still remove other snapshots. The removal job is
needed to run it.

**Blocked.** Add a second pin that shares a data file with the first and is
outside the certified chain — a snapshot from before the enrollment — so it
is not the current ref, not a branch head and not a chain pin. The removal
clauses need the enumeration: expiring the second pin while the first cut's
transaction is open must succeed and leave the shared file in place, because
the first pin is still listed; the cut must read on to its last row; and
after the cut ends and a re-enrollment moves the chain past it, expiring the
first pin must delete the shared file, because no listed snapshot references
it then. The lock clause is the first test's.

**Blocked.** Re-enroll so the cut's pin leaves the chain, then expire that
pin while the cut's transaction is open. The removal must refuse that
snapshot, because the cut holds its key, and leave its objects in place. A
pin still in the chain is refused by the chain rule with no hold, and a
current-ref pin by policy, so neither proves anything. The removal job is
needed to run it.

**Unqualified.** Re-enroll so the cursor's pin leaves the chain, fill a
`WITH HOLD` cursor over it, let its transaction commit, then expire that pin
and fetch to the end. Rows come from
the tuplestore, no object is opened, and no error is raised. The mechanism
is sound — `PersistHoldablePortal` fills the tuplestore before the
transaction releases its locks — but no test in the tree covers a `WITH
HOLD` cursor over a managed cut. This case is the test to add when the hold
lands; it is not evidence today.

**Blocked.** Start a key-taking path — `add_files`, migrate or restore —
that holds `publication_key` and is about to reference an object a removal
would delete, then start the removal. The removal must wait or refuse, and
the committed snapshot must be readable after both finish. No key-taking path
exists today, so this case cannot run until one lands. A brand-new object is
not in the removal's set and proves nothing.

**Blocked.** Break the enumeration: delete a manifest-list object, or make
one manifest unreadable. The removal must refuse and delete nothing. No
enumeration exists today, so this case cannot run until it lands.

Require a provider outage to surface `08000`, never a retention error. Red
today on the managed path, on the FDW task open, on a row read and on
ANALYZE; the FDW scan start and FDW statistics planning already map an
outage to `08000`, though the latter suppresses it.

Require a denied data read to surface `42501`, never a retention error. Red
today on every data-read path except the scoped FDW scan start; the
pending-head proof's fallback is out of scope, and FDW statistics planning
raises `08000` and suppresses it.

**Blocked.** Replace the table under the same name between steps 2 and 5.
The removal must stop at the table-UUID assertion and delete nothing. The
enumeration is needed to run it.

**Blocked.** Run two key-taking paths in opposite directions across two
tables. Both must take the keys in table-UUID order and complete without
deadlock.

**Blocked.** Compaction, when it exists, keeps its own per-table lock and
takes no `publication_key`; it must re-read the metadata after that lock and
retry if a removal deleted an object it read.

**Blocked.** Expire a pin the certified chain names, or the enrollment
anchor. The removal must refuse it and leave its objects in place.

**Blocked.** A profile that must prove a version raises `LD000` when it opens
an object without a proof and `LD001` when the provider refuses the
precondition. No profile source exists, so this case cannot run until the
slice that defines one lands.

The lock, delete-without-key, outage and denied-read cases are red today;
the removal, key-ordering, key-taking-path and profile cases are blocked,
and `WITH HOLD` is unqualified: no test in the tree covers it. No lock is
taken and the two codes are unregistered.
