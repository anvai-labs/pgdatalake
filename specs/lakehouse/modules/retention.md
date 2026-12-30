# Retained object leases for a managed cut

**Owner** Module 03 owns the hold and the two refusals. Module 01 owns the
provider proof. Module 08 makes expiry and compaction respect the hold.
Module 04 must not publish a snapshot that starts referencing an object a
removal is deleting.

**Status** contract only, behind the code.

| Piece | Today |
|---|---|
| The hold | Taken by the capture-bound cut (2026-12-25): `install_managed_cut` (`tableam.c`) takes the shared lock on `retention_key(table_uuid, pin)` once the pin is selected and before it plans the pin, under the top transaction's owner. Nothing takes the key exclusively yet, so the hold excludes no one until a removal exists. The plain managed base read, the staged managed read and the FDW read take no hold. |
| `LD000` / `LD001` | Registered in `errcodes.txt`. `retention_unproved` is not raised, because no profile source exists. |
| Absent and version-mismatch read outcomes | In `PgDatalakeReadStatus`, appended. A storage 404 maps to absent, and a failed observation to its own outcome. A refused precondition does not map to version mismatch yet: `StorageError::Precondition` also carries local integrity and transport failures, so it stays `ReadUnavailable` until the storage layer separates a provider 412 from the rest. |
| A conditional open | `get_bytes_with_meta` can bind a whole-object GET to an ETag, and `validate` binds a one-byte range probe to one; a ranged data read carries no version proof, and no profile requires one. |
| What a missing object raises | Path-dependent. A bound FDW scan start (`fdw.c`) raises `LD001` for an absent manifest list or manifest, and `0A000` when the metadata object is absent; an unbound FDW scan start raises `08000` for either (`fdw.c`), but *(2026-12-25)* it notices an absent manifest alone only once that manifest's last check no longer counts ([spec 23](../23-reader-reuse.md#checks-that-count-for-a-while--2026-12-24)). A managed cut raises `0A000` when the metadata object is absent at its observe step, and `55000` when it plans over an absent manifest list or manifest (`tableam.c`). `55000` comes from the selection and exact-plan steps (`tableam.c`) and `08000` from FDW statistics planning (`fdw_stats.c`). A data file the store reports as not there raises `LD001` from the task open and from a row read of a scan, of either table kind, bound or not, with scan helpers or without (`batch_source.c`, `helper_source.c`), from the bound COUNT (`fdw_exec.c`) and from a foreign table's ANALYZE (`fdw_analyze.c`). Any other failure there keeps its code: `53400` when the memory budget cannot fund a read, otherwise `58030` from a task open and `22000` from a row read or from a foreign table's ANALYZE. On an unbound foreign scan this differs from the scan start, where an absent manifest list is still `08000`: that step does not tell absence from the rest yet. The refresh of distinct statistics (`fdw_distinct.c`), the fetch of one row version and the rewrite at commit (`tableam.c`) do not ask what the store said and still raise `22000` or `58030` for an absent file. No managed step before the scan reaches `LD001`: the observe remap turns an absent metadata object into an observation failure, the exact-plan step raises `55000` over an absent manifest list or manifest, and the pending proof collapses its failures. A denied read and an outage are not told apart on the task-open and row-read paths yet. The [read outcome fixture](../../../src/test/lakehouse/fixtures/read-outcome-check.py) pins these for an object that is absent before the statement starts, except the three paths that do not ask, and the [helper parity fixture](../../../src/test/lakehouse/fixtures/scan-helper-parity-check.py) pins the same for a scan with helpers and for a managed table without a capture binding; neither reaches a row read on a loopback origin. |
| A profile flag for version proof | No binding-record column and no profile source. Enrollment hardcodes `s3://`. |
| An "unleased" receipt field | Does not exist. |
| The enumeration of what a table references | In the Rust core, read-only (`retention.rs`): the walk of step 2 under [Maintenance](#maintenance), a complete listing under the table's location, and the listed objects that nothing references. `lakehouse.orphan_candidates()` reports them (extension 0.8, [the report](#the-orphan-candidate-report)); nothing deletes. See [Delivery order](#delivery-order). |
| The publication key | The legacy staged publisher takes `pg_advisory_xact_lock(relid)` (`publisher.c`). No path takes `publication_key`: the bound publisher and the FDW direct writer take no publication-key lock. Binpack compaction (`rewrite_data_files.c`, #308) takes the legacy publisher's advisory lock on a managed table and no publication key. *(Corrected 2026-12-22: this row said compaction was not implemented.)* |

A managed cut selects an Iceberg pin and reads published base objects beside
locally held overlay payloads. The overlay is protected by the ledger. The
base is not: an external expiry or compaction job can remove a file between
the cut's selection and its last fetch.

The contract covers the capture-bound managed cut. The plain managed base
read — a session-backed managed table with no capture binding, not a staged
one, see below — opens its session and plan at scan
begin and its data objects per task through the last fetch (`tableam.c`),
is parallel-capable, and has the same exposure; it is a separate slice, and
the leader-only rule below does not protect it. The staged managed read
is exposed too (`tableam.c`, `install_staged_read`). It reads
`base_snapshot_id`, a pin that can lag `main`, and installs at its first
fetch, or, for a parallel read, when the leader sizes the shared state. Since
2026-12-25 it is parallel-capable as well, so the leader-only rule does not
protect it either. An FDW
read, pinned or
unpinned, has the same exposure: a pinned one names its snapshot explicitly
(`snapshot_id` or `FOR ... AS OF`), and an unpinned one resolves the current
snapshot at executor start, or the one a table answer the backend kept names
(within `lakehouse.catalog_table_ttl_sec`, 2026-12-22, spec 23 §4). Both are separate slices.

One refusal reaches all of these reads since 2026-12-25, with no hold behind
it: a data file the store reports as not there raises `retention_lost` at the
task open or the row read (see Status). On a read that takes no hold, a retry
is a new statement and nothing more.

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
crashed backend releases it with the transaction. Acquire via `LockAcquire`
under `TopTransactionResourceOwner` and restore the previous owner even on
error. An acquisition under the current owner can instead follow a
subtransaction or portal. A direct call inside a savepoint can lose its
lock on rollback. For a pre-existing cursor, `PortalRunFetch` switches to
the portal owner, so a fetch can survive that rollback even without the
top-owner policy. Closing a portal must never shorten the hold. Reacquiring
at the next fetch would leave a gap.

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
failed observation, not a lost object: it is `ReadObservationFailed`, which
the status mapping keeps out of `LD001` — and, when the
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
zero, the default. Size the removal batch to bound step 6 and retain the
keys throughout it. A deployment that needs a bound sets `lock_timeout`.
`lock_timeout` raises the lock manager's `55P03`; `statement_timeout` raises
`57014`. Both are retryable and neither is a retention error.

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

The chain alone excludes every selectable pin while the chain is intact.
A hold independently protects a pin if future online re-anchoring lets it
leave the chain during a cut. Same-scope rotation keeps the immutable
generation-one anchor. Enrollment and revocation currently require
`ACCESS EXCLUSIVE` and cannot race an open reader on that relation.
Online re-anchoring needs a durable membership checkpoint and a compatible
locking protocol before that integrated race can be tested.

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
Both map to `LD001`; today only absence is produced, because the storage
layer's `Precondition` also carries local integrity and transport failures.
The observe step's metadata-object 404 is the exception:
it is an observation failure, not a lost object, and must never become
`LD001`. The ABI has a distinct observation-failed outcome for it, because the
C mapping is by status alone and one status cannot keep the observe 404 out
of `LD001` while an absent data object is in it. The managed observe step and
a bound FDW scan start carry the distinction. The fork's
[read outcome fixture](../../../src/test/lakehouse/fixtures/read-outcome-check.py)
pins the outcome of each face for an absent metadata object, manifest list,
manifest and data file. *(Superseded 2026-12-25: this said to version the
task-open and batch entry points, because a null handle and an integer with
error text cannot carry the distinction.)* The task open and the batch read
keep their signatures. The scan session, the rows handle and a scan helper
handle each answer what their last failure said of the file
(`pg_datalake_scan_open_failure_status`, `pg_datalake_rows_failure_status`,
`pg_datalake_scan_helpers_failure_status`), and the C code that raises the
error asks them (`lakehouse_read_failure_sqlstate`). Only absence maps to
`LD001` there; the memory budget keeps `53400`, and a denied read and every
other failure keep the caller's code.
The session is asked before its next open and a helper handle before its
stop.

## Refusals

Stop before emitting any further row once the failure is observed. A file
may already be buffered or prefetched when a provider deletes it. There is
no per-row probe and previously emitted rows cannot be recalled. Retry
requires a new statement, pin selection and hold.

| Condition | SQLSTATE | When |
|---|---|---|
| `retention_unproved` | `LD000` | A cut that must prove versions opens an object without a proof |
| `retention_lost` | `LD001` | A required object is absent, its version differs, or the provider definitively refused the version precondition |

An unknown object state must surface `08000`. A permission failure must
surface `42501`: today the scoped FDW scan start and the managed observe step
do, for a catalog pointer outside the approved root and for a catalog that
refuses the table. A provider that refuses the metadata object itself is
reported there as an I/O failure, `08000` at the scan start and `0A000` at
the observe step. The unscoped FDW attachment raises `08000`, and the managed
selection and exact-plan steps raise `55000`. For a failure other than an
absent file, the scan's task open raises `58030`, a row read after the task
is open raises `22000`, and ANALYZE of a foreign table raises `22000` while a
managed table's raises `58030`: these paths do not yet tell a denied read or
an outage from the rest. A permission failure during the pending-head proof
is different: the proof catches it and returns unknown, so the cut falls back
instead of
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

Only a dedicated maintenance backend that never installs reader cuts may
run deletion. A SQL entry point queues work for that backend. Reject inline
execution, even for a privileged caller. A backend can acquire an exclusive
advisory lock over its own shared lock, so try-lock alone cannot enforce this.

A removal for table `T` runs as one unit.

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
3. Under the key, take a fresh PostgreSQL snapshot and read **all** live
   bindings, local anchors and durable reservations for the UUID. Refuse
   stale isolation snapshots or incomplete coverage. Exclude every anchor,
   every pin in any certified chain, the current ref and every branch head.
   Exclude tags unless an explicit force request names the tag and expected
   snapshot for atomic removal in step 5. Another tag or any other exclusion
   still protects the snapshot. Refuse if reservations cannot be fenced as
   described below. For each remaining candidate, try the exclusive
   `retention_key(T, pin)` with `pg_try_advisory_xact_lock`. Retain every
   snapshot whose lock is unavailable and all objects it references.
4. Recompute the retained set as every listed snapshot minus the ones whose
   keys the job took, tracked by snapshot identity rather than key value so a
   hash collision with an excluded pin cannot drop it, and mark for deletion
   only objects that no retained snapshot references.
5. Commit the metadata removal first. Require the same UUID, metadata
   version, complete snapshot and ref set including absent or new refs.
   Remove any designated tag atomically with its eligible snapshot, asserting
   the expected tag target. The current `AssertTableUUID` and
   `AssertRefSnapshotId` on main alone cannot enforce this. Require
   conditional replacement of the exact metadata version or equivalent
   writer exclusion through deletion. Local anchors are protected by the
   PostgreSQL key, outside the catalog assertions. Record an independently
   durable pending maintenance operation under the fence before submission.
   On conflict stop. On an unknown outcome delete nothing and keep that
   fence until reconciliation proves a terminal outcome. A crash after a
   successful commit can leave unreferenced objects for a later orphan pass.
6. Delete the marked objects second, holding every key until the deletions
   are done. A crash between 5 and 6 leaves orphans, never a listed snapshot
   over missing files.

Hold the publication and pin keys through deletion. A catalog commit
does not end the maintenance transaction. A durable maintenance intent
must be visible independently of this transaction, including after backend
failure. Use a separate durable coordinator or catalog fence. Never wait
for another transaction that needs the same advisory key to persist the
intent. While pending, fence conflicting publication, enrollment and
maintenance across restart. Reconcile in-flight deletes before releasing
the fence. Retry conflicts from step 1 with backoff.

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

### Publication and orphan removal

All paths use the same UUID and coordination domain. Serialize every binding
and anchor mutation, including initial enrollment, revocation and replacement,
under `publication_key(T)`. After taking it, refresh metadata and local state
and revalidate the target and its complete ancestry. Refuse stale enrollment.
The catalog cannot assert PostgreSQL rows in `managed_read_anchors`.

Before the first upload, register a durable reservation for an immutable,
unique object namespace or exact object set under the publication key.
Commit it independently of the writer transaction. This applies to the
bound and legacy staged publishers, streamed FDW writes during INSERT,
and compaction, even on the current ref. A write waiting for PRE_COMMIT
can outlive any orphan grace period. For existing objects (`add_files`,
migrate, restore or a noncurrent base), register before reading, revalidate
retention under the key and reserve every dependency. Refuse a missing
dependency. Keep the current-ref parent assertion at commit.

Before submitting a catalog change, durably mark its operation, expected
base and dependencies unresolved in the same independent coordinator.
Serialize registration, transitions and release under the publication key
in short transactions. The writer must have confirmation of durability
before it issues the corresponding I/O. This permits network work outside
a writer's lock transaction. A crash releases advisory locks while a
delayed request can still commit. Clear only on proven terminal outcome
with all uploads settled and stale senders fenced. A timeout, lease expiry,
single negative metadata read or process exit proves no such outcome.
If exact reconciliation or durable isolation is unavailable, disable
destructive maintenance.

For both expiry and orphan sweeps, conservatively defer the table while
any active or unresolved reservation remains. Registration cannot pass a
removal holding the key. An orphan sweep also requires the same backend,
complete enumeration, durable maintenance fence and writer exclusion
through the last delete. Exclude every reachable object including current
and retained metadata, manifests and sidecars. Limit candidates to proven
table-owned paths outside the grace window. Refuse ambiguous ownership.
If another database or external catalog writer can bypass the protocol,
require equivalent catalog-side exclusion covering every ref and path
through deletion or refuse. A one-time main-ref check is insufficient.

These fences and reservations are prerequisites. The current publisher
lock by relid and a future compaction lock by relid cannot supply them.
*(Corrected 2026-12-22: the compaction lock is no longer future. Binpack
takes the publisher's advisory lock by relid, and that lock still cannot
supply them.)*

## Delivery order

Removal is the last step, and each step before it lands with its own tests.

| Step | What lands | State |
|---|---|---|
| 1 | The enumeration, the listing and the candidates, in the Rust core. Read-only. | Landed with this section (2026-12-22). |
| 2 | Read-only candidate report | [SQL availability][report-sql] |
| 3 | [The hold](#the-hold) and the two refusals on the capture-bound cut. | The hold landed 2026-12-25, with the first Acceptance case except the direct inspection of the acquisition owner, which is shown by behaviour only, and the inline expiry, which needs a removal. Of the two refusals on the task-open and row-read paths, `retention_lost` for an absent data file landed 2026-12-25 (see Status for the paths it leaves out); `retention_unproved` needs a profile that must prove versions, and none exists. |
| 4 | The publication key on every writer, the durable reservations and the maintenance fence of [Publication and orphan removal](#publication-and-orphan-removal). | Not started. |
| 5 | Snapshot expiry: the metadata removal of step 5 under [Maintenance](#maintenance), dry run by default. | Not started. Needs step 4. |
| 6 | Deletion of the marked objects, and an orphan sweep that deletes. | Not started. Needs steps 3, 4 and 5, and a proof that the swept paths belong to the table. |

**Step 2 · 2026-12-28.** The [report][report-sql] landed in the fork
in extension 0.8 (#622). On stock PostgreSQL 19, #745 adds
it in `lakehouse_managed`. The generated 0.15 install script includes
the fork's 0.7 to 0.8 update. The managed source list includes
`orphan_report.c`. The reader extension alone does not install the
function. This is build evidence only. It does not qualify a stock
report run, expiry or deletion.

[report-sql]: #the-orphan-candidate-report

*(2026-12-27: by the owner's decision steps 4 to 6 are no part of the
roadmap's R2 gate. They are the train R2b of
[the roadmap](../12-roadmap.md#release-trains), after R2. R2 keeps the
read-only report of orphan candidates in steps 1 and 2. Step 3's state
says what of it has landed. Its inline expiry needs a removal and so comes
with R2b; whether R2 waits for the rest of step 3 is not decided. Today
nothing here removes a snapshot or a file: step 5 will remove snapshots from
a table's metadata, and step 6 will delete objects.
Whether snapshot expiry run from another engine is safe on a table this
extension writes has not been checked.)*

Step 1 fixes three rules that every later step inherits.

- **Complete or refused.** The walk reads every snapshot's manifest list and
  every manifest those lists name, once each, as a scan reads them. A missing
  or unparseable one, a manifest that is not the length its list declares or
  holds fewer added, existing or deleted files than its list counts, a path
  outside the table's location, and a walk or a listing over its limits each
  refuse the whole table. No partial answer is returned. More files than counted
  are accepted, because before pull request 618 (2026-12-24) an append by this product wrote
  a count it did not know as zero for a manifest it carried forward. An append
  now counts such a manifest, but manifest lists written before keep the zeros.
  Every list reference is checked against the measured byte length and
  counts of the canonical object, including a reference seen after a
  successful decode. The partition spec, effective content, adding
  snapshot and explicit sequence must agree. A missing legacy v2
  sequence leaves the first explicit value in force. A v3 reference
  must also agree on sequence presence because a row may inherit it.
  Table metadata declares no length for a manifest list, so whoever fetches one for the walk
  must refuse a body shorter than the object.
- **One spelling.** Objects are compared by URI. A key that the storage
  client would re-encode (among others a `%`, an empty path segment, a
  control character, a character outside ASCII) can name one object in a
  manifest and another in a listing, so such a key refuses the table instead
  of being compared; so does a referenced path that ends in a delimiter or
  is the location itself, and a location whose own key is not plain. A
  listing loses a key's trailing delimiter: a directory marker beside the
  keys under it is left out of the listing, and an empty directory's marker
  is listed like an object.
- **Keeping wins.** A manifest entry marked deleted still counts as a
  reference, and so do the metadata files the metadata log retains and the
  statistics files. A candidate must also be older than a cutoff the caller
  gives. `metadata/version-hint.text`, which a file-system catalog keeps and
  no metadata references, is never a candidate. Candidates are a report: an
  upload that has not committed yet looks the same as an orphan, which is why
  deletion waits for step 4. The scope is the location the metadata declares
  for itself, so if another table's location lies under it, that table's
  objects are candidates too. Step 1 does not prove
  [ownership](#maintenance); step 2 must say so in its report, and step 6
  needs the proof.

The enumeration is a host capability: the Reader build does not carry it.

### The orphan-candidate report

```sql
SELECT * FROM lakehouse.orphan_candidates('sales.orders', older_than => '7 days',
                                          max_objects => 100000);
-- file_path | file_size_in_bytes | last_modified
```

Step 2. `orphan_report.c` resolves the table as the file inventory does and
`ffi/orphans.rs` runs the three functions of step 1.

- **Who.** The table's owner, after an administrator grants EXECUTE: PUBLIC
  has none. The caller needs what the file inventory needs: SELECT on the
  table, and for a foreign table USAGE on its server and a user mapping of
  their own.
- **What it reads.** The catalog is asked for the table, never a kept
  answer. The table's location is listed once. The catalog is then asked
  again, and the metadata it names now is walked: each manifest list and
  each manifest once. When it names the same metadata file as before the
  listing, the bytes fetched then are walked: a metadata file is written
  once, and a store where one is rewritten in place is not supported. A file committed while the listing ran is therefore
  referenced by the walk and is not reported. A listed object outside the
  location the walk found refuses the table, so a table that moved in
  between to a location that does not hold the listed one is refused.
- **What it returns.** Each listed object that the walk does not reference
  and that was last modified more than `older_than` before the call. The
  time of the call is the database server's and the time of modification
  is the object store's, so a difference between the two clocks moves the
  margin by as much. `older_than` is the caller's margin for uploads
  in progress; with `'0'` an upload that has not committed is returned too.
- **Refusals.** The rules of step 1, as one error and no rows: `0A000` for
  a table with more than `max_objects` listed or referenced objects, a
  metadata file over 8 MiB, a manifest or manifest list over 64 MiB, or a
  name, manifest or location the enumeration refuses; `58P01` when a
  metadata file, manifest list or manifest the table names is absent;
  `42P01` when the catalog does not know the table; `42501` when the object
  store denies the read of one of those files; `08000` for any other
  failure to read. Among those are a catalog that refuses the caller's
  token, a listing the store denies, a user mapping without the storage
  keys the store needs, and a listed key the storage client cannot take
  (an empty or dot segment, or a control character): the last is a lasting state of the bucket
  that reads as a failure, where the same name in a manifest is `0A000`. An infinite `older_than` or one with a
  negative field (`'1 day -1 hour'` too), a `max_objects` outside 1 to
  1,000,000 and a NULL argument are refused with `22023` before any
  request. The ceiling is there because the listing and the referenced set
  are held in memory PostgreSQL does not account for.
- **What it does not say.** A returned object is a candidate. Ownership is
  not proved: an object of another table whose location lies under this one
  is returned as well. Nothing is deleted, and no function of this version
  deletes.
- **Not yet.** A foreign table on a bound read server is refused with
  `0A000`: the bound observation keeps neither the metadata location nor a
  storage handle for the walk. The [stock managed build][stock19]
  does not change that restriction.
- **Cancellation.** A cancel, a statement timeout or a termination ends
  the listing and the fetches. The catalog requests are not interrupted:
  a cancel, a termination or a fast shutdown waits for the one in
  flight, and for any that follow it before the next fetch, with the
  table's lock held. A call does not return to PostgreSQL between its
  steps, so until it ends its backend also takes no part in an operation
  that waits for every backend, such as `DROP DATABASE` of another
  database.

[stock19]: 06n-pg-compat.md#managed-tables-on-postgresql-19

## Acceptance

**Red first.** Install a cut over at least two data files and require exactly
one lock on `retention_key(table_uuid, pin)` and none on any other retention
key. A second session reading the same pin must not block.

Compare a direct subtransaction acquisition with first FETCH of an older
portal inside a savepoint. Roll back to the savepoint and probe from a
second backend before another FETCH and after CLOSE. Require the cut's
hold through transaction end, then require release. Inspect the acquisition
owner directly to distinguish portal, subtransaction and top ownership.
Also attempt expiry inline in the reader backend. It must refuse or queue
even when a raw exclusive try-lock would succeed.

Disable prefetch and delete the next unopened required file without taking
the key. Require `LD001` at the first observed absence before any subsequent
row. Exercise task open and batch failure separately. A buffered read alone
does not prove loss detection.

**Blocked.** A deleter that takes the key must refuse that snapshot and leave
its objects in place; it may still remove other snapshots. The removal job is
needed to run it.

**Blocked.** Add a second pin that shares a data file with the first and is
outside the certified chain — a snapshot from before the enrollment — so it
is not the current ref, not a branch head and not a chain pin. The removal
clauses need the enumeration: expiring the second pin while the first cut's
transaction is open must succeed and leave the shared file in place, because
the first pin is still listed; the cut must read on to its last row; and
after commit and a qualified checkpoint that retires all protecting
chains, expiring the first pin must reclaim the file if no reference remains.

**Blocked.** First isolate the lock rule with a synthetic shared hold over
an otherwise eligible pin. Expiry must skip it until release. Repeat with a
real overlapping cut only when online re-anchoring is available. Separately
exercise a `WITH HOLD` cursor, commit to materialize it, then perform an
eligible anchor change and expiry and fetch to completion without further
object opens. Same-scope rotation cannot create this case.

**Blocked.** Pause streamed INSERT after upload beyond the grace period.
Run a prefix sweep, resume PRE_COMMIT and verify every published file.
Repeat with a reserved old object, and with a crash after sending a commit
whose catalog application is delayed until after restart. Both expiry and
orphan cleanup must defer even after a negative read, until reconciliation
proves completion. Simulate a maintenance crash with a delete in flight and
verify conflicting operations remain fenced.

**Blocked.** Race initial enrollment and anchor mutation against removal
in both lock orders. Require fresh validation and protection for every live
binding. Add an external branch without moving main and require exclusion
or refusal. Force removal of one tag with a second protecting tag, then
repeat with only the named tag. Require atomic removal only in the latter
case and only if the expected target still matches.

**Blocked.** Break the enumeration: delete a manifest-list object, or make
one manifest unreadable. The removal must refuse and delete nothing. No
enumeration exists today, so this case cannot run until it lands.
*(2026-12-22: the enumeration exists in the core, and its unit tests remove
and corrupt a manifest list and a manifest and require the refusal. No
removal exists, so the case as written stays blocked.)*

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

**Blocked.** Compaction must reserve its objects and revalidate its
base after acquiring its own per-table lock. Retry on a changed base.

**Blocked.** Expire a pin the certified chain names, or the enrollment
anchor. The removal must refuse it and leave its objects in place.

**Blocked.** A profile that must prove a version raises `LD000` when it opens
an object without a proof and `LD001` when the provider refuses the
precondition. No profile source exists, so this case cannot run until the
slice that defines one lands.

The lock case is green for the capture-bound cut since 2026-12-25
(`managed-cut-sql-check.py`), without the direct inspection of the
acquisition owner and without the inline expiry. The delete-without-key
case raises `LD001` since 2026-12-25, but no test in the tree runs it as
written above: the read outcome fixture removes the file before the
statement and reaches only the task open, and a read that fails after the
open is exercised by a C fixture and a unit test, not through SQL. The
outage and denied-read cases are red today; the removal, key-ordering,
key-taking-path and profile cases are blocked, and `WITH HOLD` is
unqualified: no test in the tree covers it.

## Superseded · 2026-12-28

The report was fork-only until #745 included its SQL and C source
in the stock PostgreSQL 19 managed build. The bound read server
restriction and the R2b removal gate are unchanged.

## Superseded · 2026-12-22

An unpinned FDW read was said always to resolve the current snapshot at
executor start. A backend now keeps a table's
answer within `lakehouse.catalog_table_ttl_sec` (default 300 s), ended by any commit
of this instance ([spec 23](../23-reader-reuse.md) §4).
