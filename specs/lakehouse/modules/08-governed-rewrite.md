# Governed rewrite of a protected table

**Proposed · 2027-01-01.** Nothing here is implemented. The owner chose the
directions marked *decided* on that day. Extends the
[sorted rewrite](08-sort-aware-rewrite.md) and the [tiers](08-tiered-sort.md) to
tables under the [protected read contract](03c-managed-rls.md) ·
[Technical debt, step 4](../TD-sort-aware-rewrite.md)

## Problem

A table with forced row security refuses every rewrite. Its files stay in arrival
order, so a reader of one key opens many of them. Seven checks stand in the way:

| # | Where | What it refuses |
|---|---|---|
| 1 | `lakehouse_inventory_options` | Any table with row security. The file list and table health use it too, and stay refused |
| 2 | `lakehouse.rewrite_data_files` | A bound origin |
| 3 | `lakehouse_inventory_managed_options` | Any capture-bound table, with or without row security |
| 4 | `managed_rewrite_base` | Any segment with an authority, so every table that ever captured a row. Also a staged table without a base pointer, which an enrolled table does not have |
| 5 | `metadata` in `ffi/rewrite.rs` | A table that holds a certified publication |
| 6 | `ManagedAncestry::certify` | For readers: any snapshot above the anchor that is not an append |
| 7 | `lakehouse.get_managed_read_additions` | For readers: the members of a snapshot without a publication claim are unknown, and so are those of every later one |

Checks 6 and 7 matter most. With only the first five lifted, a rewrite would
succeed and every protected read of the table would then fail. Seen on 2027-01-01 at
`100422338c0`: an unprotected foreign table over the same files was rewritten with
each strategy, and the next protected read failed with `0A000` each time.

## Scope

Unpartitioned v2 tables without Iceberg deletes, enrolled with an anchor, on the
fork. Strategies `sort`, `sort_tiered` and `binpack`, with the selection, limits
and order rules they have today. So `binpack` needs at least two input files. Off by
default.

Not in scope: v3, partitions, scheduling, expiry of old snapshots, engine DELETE on
a protected v2 table, and ordered SQL execution.

## Authority

*Decided: a separate grant for each table.*

| Control | Who sets it | Default |
|---|---|---|
| `lakehouse.governed_rewrite`, by reload only | Server operator | off |
| Table option `governed_rewrite` | Table owner | off |
| `lakehouse.grant_governed_rewrite(binding, role, mapping, …, ttl)` | Extension owner | none |

All three are needed, and the table must have `ENABLE` and `FORCE` row security.
Without the grant the call fails with `42501`. Without one of the others it fails with
`0A000`. Both come before any request. `lakehouse.revoke_governed_rewrite(binding,
role)` ends a grant.

The grant names one capture binding, one role and that role's own user mapping with
`purpose 'maintain'`. It expires and can be revoked, like a read grant. Neither a
read nor a send credential works in its place.

The maintainer needs no SELECT, INSERT, UPDATE or DELETE, and no membership in the
owner. The operation returns no rows. Its receipt has the status, the operation ID,
both snapshot IDs, and the counts of files, rows and bytes. It has no paths, no key
ranges and no values. The counts include rows that no policy shows to the
maintainer. The credential it holds can list the same objects, so they reveal
nothing new to it. Errors follow the same rule.

`lakehouse.rewrite_data_files`, the file list and table health keep refusing a
protected table with `42501`.

## Call

```sql
CALL lakehouse.rewrite_governed_table(
  'sales.orders', snapshot_id => 123456789, strategy => 'sort',
  min_input_files => 1, receipt => NULL);
```

A procedure, since it commits between its steps. It runs as a statement of its own,
like `lakehouse.authorize_publication_send`.

| Step | Transaction | Effect |
|---|---|---|
| Prepare | 1 | Check the authority, prove the source, sort, upload files and manifests, seal the catalog request |
| Record | 2 | Check the authority again and record the **intent**. Local and short, without a request |
| Publish | 3 | Send the sealed request, look at the table, store the outcome |

The intent must be durable before the request is sent. Otherwise a crash between
the two would leave a `replace` in the catalog that no reader can prove, and every
protected read would fail until someone repaired it. Appends already work this way.

`dry_run => true` stops before the first upload and records nothing.

**The source has to be provable.** If the members of the named snapshot are unknown,
the call fails with `55000` before the sort. That is so after another writer has
committed to the table. Reads stay below such a snapshot and would not use the new
files. `lakehouse.reenrol_managed_capture` is the way back, and the error names it.

**Only the library records an intent.** A reader trusts a recorded intent, and the
maintainer holds store and catalog credentials. So no role gets EXECUTE on the function
that records one, and the maintainer cannot seal a request of its own making.

The sealed request demands the table UUID, the parent, the schema and the spec. The
sorted rewrite of today also demands the default sort order. This one does not: if the
order changes meanwhile, the new files are less useful and not wrong.

## The replacement edge

*Decided: a recorded edge, no new anchor.* One row for each operation, in a new
ledger table that PUBLIC cannot read:

- the table UUID, by which it is looked up, and the capture binding for information;
- the operation ID, parent and proposed child;
- the operation digest, as the sorted rewrite defines it, with the number of the attempt;
- the sealed request with its digest, and the digest of the manifest list;
- the role, and the state: open, verified or closed.

**What it claims.** The child has exactly the members of its parent. The rewrite
adds and removes no segment.

**How a reader uses it.**

1. `certify` walks the ancestry and returns each `replace` above the anchor as
   *unproved*. It still refuses every other operation.
2. The host asks the ledger for the edge of each of them, under a fresh snapshot.
3. An edge proves the step if its sealed request matches the snapshot in the catalog:
   the same checks as for a pending append. The state of the edge does not matter, save
   that a verified one needs no second look at the digest of the manifest list.
4. The members of a proved child are those of its parent, with no additions.
5. One `replace` without proof makes the whole read an invalid proof (`0A000`), also
   if an older pin would do. Another writer's compaction gets the same answer as
   today.
6. *Decided: only on a standby.* There the ledger arrives later than the catalog's
   answer, so a missing edge proves nothing. During recovery such a `replace` counts as
   unknown, like an append without a claim, and the read takes an older pin. Its rows
   are right: they are those of the older pin and the overlay.

Selection of the pin and the overlay does not change. Since parent and child have the
same members, either one is correct for any SQL snapshot.

**What an open reader sees.** A running scan keeps its pin and holds it
([retention](retention.md)). A later statement, in the same SQL snapshot too, may
choose the child. The rows are the same. No scan reads files of both.

## Staged rows and publication

*Decided: leave them and continue.* The rewrite takes published files only. Staged
segments stay in the overlay with their state untouched. Capture takes no new lock.

An append that loses the race for its parent is stuck today. The ledger keeps one
attempt for each operation, and the step that plans a definitely refused one again is
designed in [04a](04a-publisher-recovery.md#when-a-second-append-is-safe) and not
built. So a rewrite must never overtake an append whose send is recorded.

**One rule.** An append and a rewrite are never on their way from the same parent at
the same time.

| Who records | Finds | Result |
|---|---|---|
| Rewrite | A recorded append of the table that is not verified | The rewrite gives way: `40001` and no intent. Call again with the new snapshot |
| Rewrite | The same, but that append can [no longer land](#recovery) | `55000`. The append is stuck, and calling again does not help |
| Rewrite | `main` is no longer the snapshot that the caller named | `40001`, as early as it is seen |
| Rewrite | A claim that has recorded no send | It goes on. The publisher prepares on the new head |
| Rewrite | Another open intent of the table | [Settles that one](#recovery), then `40001` |
| Publisher, before it looks at `main` | An open intent of the table | [Settles it](#recovery). Its next dispatch prepares the append |
| Append | An edge that was not there, or not settled, before the publisher looked at `main` | It records nothing, `40001`. Its next dispatch prepares on the new head |

The last row matters most. A rewrite may be recorded, land and settle while an append is
being prepared, and that append then has an old parent. So the publisher notes the
newest edge of the table before it looks at `main`, and the function that records the
send compares. An edge that was settled before that look is no obstacle, also on the
same parent. That is the case of a catalog that went back to the parent.

**Nobody waits for a lock while a request runs.** The functions that record a send and
an intent both take `publication_key(table)` ([retention](retention.md)), look, and
write, in one local transaction. The worker and the procedure set READ COMMITTED for it
themselves, since an older snapshot could miss what the other side has just committed.
The order is the claim, then `publication_key`, then the edge. The function that
records a send already holds its claim. The rewrite locks no claim.

**What a rewrite costs a publisher.** Sorting and uploading delay nobody. Between the
intent and its outcome a publisher spends one dispatch on settling the rewrite, or two
if the catalog refuses the request, and up to six if it keeps failing. Each has at most
three catalog requests and two small ones to the store, whatever the size of the rewrite.
Like today, a dispatch that takes more than 20 s is stopped, and the next one continues
from the recorded state. The publisher goes on to other tables after that. Staged rows
are readable meanwhile and writers do not wait. If the catalog does not answer, appends
cannot be published either.

**Cost of giving way.** On a table that publishes more often than a sort takes, a
rewrite can lose every time, and its uploads are wasted. Moving a finished sort onto a
newer head that only appended would solve this. It needs a proof of its own and is
left for later. The [status view](#recovery) counts the calls that gave way.

**Length of a history.** A read follows at most 512 snapshots, the anchor included, and
refuses the table after that. Each publication uses one today and each rewrite will. At
one publication a minute that is reached in under nine hours. Re-enrollment starts a new
count. Every catalog request also takes longer the more snapshots the table metadata
holds, and a fence adds one until expiry removes it. So no limit here assumes a fast
catalog, and the drill of slice 3 uses a table with a long history.

## Recovery

Nobody has to come back for an interrupted rewrite, and no time limit is involved. The
next publisher of the table settles what it finds, and so does the next call for the
table.

**When a request can no longer land.** A v2 catalog refuses a snapshot that has a parent
and whose sequence number is not above the table's `last-sequence-number`. The sealed
snapshot has one fixed number. So as soon as the table's number has reached it, the
request has landed or never will. This also holds if `main` is moved back, if another
branch used the number, or if old snapshots have expired. Only a catalog that is itself
restored to an older state counts from there again.

**How to get there.** A refusal proves nothing by itself, and a catalog can refuse the
sealed request for good while the number is still free. For example, Iceberg's Java
library up to 1.10 does so if a table property changed more than a minute after the
sealing. So the next step takes the number away. It adds a **fence**: a snapshot with that
sequence number and the current time, or that of the last table update if it is later. Its
parent is the snapshot that `main` names then, and it has its own copy of that one's
manifest list. No branch names the fence, so `main` does not move and nobody reads it.
Snapshot expiry removes it. The copy is needed because expiry deletes the list of a
snapshot that it removes.

Seen on 2027-01-01 with the released Iceberg Java libraries 1.7.1, 1.8.1, 1.9.0, 1.9.2,
1.10.0, 1.10.2, 1.11.0 and 1.12.0: each took the fence, then refused the sealed request,
and took the next append. The current source of the Rust library has the same two
rules. The drill of slice 3 has to show it on a catalog service.

| State of the intent | What the next publisher or call does |
|---|---|
| None. Files may be left in the store | Nothing to settle. A call starts again. The files wait for an orphan cleanup |
| The number is reached, and the child is in the history of `main` and matches the sealed request | Marks the edge verified |
| The number is reached, and it is not so | Marks the edge closed |
| The number is not reached, and no refusal is recorded | Compares the digest of the manifest list, sends the same request and looks again. It records a refusal if the catalog has definitely refused and the number is still not reached, or if the list is missing or differs. After a timeout, a 401, a 403, a 429 or a 5xx it only counts, and the next dispatch sends again. The fifth such answer is recorded as a refusal, since the fence is safe at any time |
| The number is not reached, and a refusal is recorded | Adds the fence and looks again |
| Edge verified or closed | No request that writes |

- **Sending twice is safe.** The request names one snapshot ID and one parent, and the
  second copy meets a number that is taken.
- **Files.** The manifest list is uploaded last, after the store confirmed every other
  file, and an orphan cleanup must spare the files of an open intent. So the list
  stands for all of them. A file that the store loses later is a lost object for a
  reader as today.
- **Status.** The identical call returns `replayed` if its child is in the history of
  `main`. If its edge is verified or closed, the child is not in that history and `main` is
  the named snapshot, it starts again as the next attempt. If `main` has moved, it gets
  `40001`. A lost reply is `40003`.
- **Who may settle.** The right to rewrite is checked when the intent is recorded. The
  publisher cannot choose anything after that: it checks the digest and target of the
  stored bytes and sends them, or it ends the rewrite with a fence. It can neither seal
  nor change one. Its send credential may already commit to this table. So it gains
  nothing, and the maintainer gets nothing beyond what it was allowed when it recorded
  the intent.
- **A change to the publisher's role.** Today a send credential may not look up an
  outcome. It gets that right for the edge of a rewrite only. An edge changes no
  member and publishes no segment. The outcome of an append still needs the separate
  lookup role.
- Readers need nobody to settle it: the intent proves the child.
- **Revocation.** It stops the maintainer's next step. It cannot recall a request that
  may be on its way, so a recorded intent is still settled. That changes no visible row.
- **What an operator sees.** `lakehouse.governed_rewrite_status` has one row for each
  open intent: table, operation ID, age, and whether a refusal is recorded. For each
  table it also has the time of the last rewrite, and since then the number of calls
  that gave way and of those that met a stuck append. So a table that never gets its
  turn is visible. It is not granted to PUBLIC.

## Deletes and restore

*Decided: tombstones in a heap table.* A protected v2 table refuses DELETE. A protected
read also refuses a subquery in the statement and in a policy (`0A000`). What works
today is a policy that calls a function, and the function looks for the tombstone:

```sql
CREATE FUNCTION sales.is_deleted(s bigint, r bigint, q bigint) RETURNS boolean
  LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp
  AS $$ SELECT EXISTS (SELECT FROM sales.deleted
    WHERE scope = s AND received = r AND seq = q) $$;
CREATE POLICY own_rows ON sales.orders FOR SELECT TO reader
  USING (scope = 3 AND NOT sales.is_deleted(scope, received, seq));
```

The function runs with the rights of the reader. So the reader needs EXECUTE on it and
SELECT on `sales.deleted`, and it can call the function itself. For that reason
`sales.deleted` has forced row security with the same scopes as the table: a call for
another scope finds nothing. A policy there that hides too much would show a deleted row.

The fixed `search_path` is required. Without it, a reader who may create an operator in
some schema can replace `=` inside the function, and every deleted row comes back.

Seen on 2027-01-01 at `100422338c0`, with PL/pgSQL and SQL functions: rows and
`count(*)` both leave the deleted rows out, also if the tombstone is newer than the
plan, and a call for another scope returns false. The function runs once for each row
that it sees, so a count over a large scope costs as many index lookups.

The rewrite therefore keeps every row, and a restore needs no special case. A hidden
row stays in the files. Removing it is separate work.

After a restore the ledger, the catalog and the objects can disagree:

| Restored | Result |
|---|---|
| PostgreSQL to before the rewrite, catalog after it | The child has no edge, so reads are refused. They must not fall back |
| PostgreSQL after the rewrite, catalog before it | The edge names a child outside the ancestry and is ignored. Reads use the parent, and the next append or rewrite starts there |
| All three to one point | Reads are as at that point |

The way back from the first row is `lakehouse.reenrol_managed_capture` at the lake's
head, if the restored ledger has no unpublished row. If it has some, an operator
needs a tool that proves the child from its manifests. That tool is part of the restore
slice, not of the first one.

Re-enrollment needs one more check. It refuses a head above which this ledger has
published, and one of its two tests for that uses the recorded parent of each append. A
rewrite hides such an append in two ways. With P, the rewritten C and an append on C, a
mistaken P would be accepted. With an append on P, a catalog that went back to P and
then the rewritten C, the true head C would be accepted. In both cases the appended rows
would be missing without an error.

Snapshots that edges connect have the same members, so they count as one. The check
follows the recorded edges from the attested head up to the oldest parent, and from there
down to every child. It refuses if any snapshot among them is the parent of a published
append.

An edge belongs to the table and not to one enrollment. So an intent that is open during
a re-enrollment still proves its child if the request lands later, and the next publisher
settles it.

## Cut identity for a consumer

*Decided: two values. The interface needs the consumer's agreement before any code.*

```sql
BEGIN;
SELECT access FROM lakehouse.managed_read_identity('sales.orders');  -- 1
SELECT … FROM sales.orders WHERE …;
SELECT cut FROM lakehouse.managed_read_identity('sales.orders');     -- 2
COMMIT;
-- just before delivery, on the primary:
SELECT access FROM lakehouse.managed_read_identity('sales.orders');  -- 3
```

| Value | Changes when | Use |
|---|---|---|
| `cut` | Table, enrollment, pin or overlay changes. So also after a publication or a rewrite | Pages of one result must carry the same one |
| `access` | The rights listed below change | See the rule |

**The rule.** Deliver rows only if `access` is equal in 1 and 3 and `cut` is not NULL.
Otherwise discard them. An empty result with a NULL `cut` says that nothing was visible
just then. It is not a page of any cut.

Both values are opaque. Compare them with `=` only. They have no order.

**`access`** is computed at each call from the newest committed catalog rows, also
inside an older snapshot. It is not attached to a read. Call 1 comes before the
read is planned or its cursor opened, so a right lost at any time after that shows in
call 3.

A commit becomes visible a moment before other sessions are told to drop what they have
cached. A read in that moment still uses the old rights, while call 1 would already see
the new ones, and then call 3 would be equal. So the function compares the newest rows
with what the session has cached, and waits while they differ. It also takes the lock of
a read on the table. Policies and row security flags have no version in the cache, and a
change of them holds an exclusive lock until the others are told. All waiting together
lasts one second at most. Then the function returns NULL, and the consumer asks again
later.

The function checks the rights first, and a role without them gets NULL without a lock.
It gives the lock back before it returns.

- It covers the reader's role and all roles it is a member of, directly or not. Also
  the owner, the privileges on the schema, the table and its columns, the row
  security flags, the policies, the functions that a policy calls directly, the
  reader's read grant and its credential mapping.
- It is NULL when a protected read would be refused: a server switch or table option is
  off, the enrollment or the grant is revoked, the grant has expired, or a privilege is
  missing. NULL equals nothing, so nothing is delivered.
- It differs after a REVOKE and the same GRANT again, since it is built from row
  versions. It can change without a change of rights. That costs one reload and is safe.
- Renewing a read grant in time does not change it. The grant gets a counter that goes
  up when it is revoked, and when it is given again after it was revoked or had expired
  by the clock.
- **Limit.** A change inside something that a policy's function uses does not show: a
  table of grants, a setting, another function. The consumer's own fence covers these.
- **Limit.** After a physical restore, and after a failover that lost transactions, an
  old value can come back. Discard all buffers then.
- **Limit.** A right lost between call 3 and the delivery itself is not seen.

**`cut`** is that of the last read of this table that started in this transaction.

- It is NULL if there was none, if the role has changed since, or if the read's
  savepoint was rolled back. It is also NULL if two reads with different cuts started
  since the last call. So call it after each read, and use one cursor at a time.
- A second statement, since protected reads admit only a direct scan or a plain
  count, and a read without rows has no row to carry a value. A policy that lets
  nothing through can make the planner drop the scan, and then `cut` is NULL.
- **It does not cover tombstones.** A new tombstone changes the rows and neither value.
  The consumer needs a version of its own for them, read in the same transaction.
- **What it reveals.** It changes with every commit to the table, also of rows that the
  reader may not see. So a reader that asks again and again learns that others write,
  but not who, what or how much. It shows no path and no snapshot ID.

Every role may call the function. `lakehouse.managed_read_cut_evidence()` stays what it
is, for fixtures and operators.

## Versions

One extension step, 0.16 to 0.17, on the fork and in the stock managed package.
Version numbers stay 0.x.

| Library | SQL | Protected read after a governed rewrite | Governed rewrite | Publication |
|---|---|---|---|---|
| 0.17 | 0.16 | Refused: no edge can be looked up | `55000`, asks for the update | As today |
| 0.16 | 0.17 | Refused, as today | The library has no such function | `40001` while an intent is open. It cannot settle one, so it waits for a newer library |
| 0.17 | 0.17 | Works. On a standby that lags, reads take an older pin | Works | Works |

The order of an update is: the library on every server and standby, then the SQL, then
the switch. A standby with an older library refuses protected reads of a rewritten
table.

Reads of tables that were never rewritten work in all three. Going back to older
binaries after a governed rewrite closes the table for protected reads. The notes for
operators have to say so.

## Received time

*Decided: `bigint` microseconds.* The sorter takes only `int` and `long`. The model
table is `scope bigint`, `received bigint` descending and `seq bigint` as the
tie-breaker. The bounds of the first key alone choose the files of a tier, so
received time does not steer them.

## Acceptance

[Fixture](../../../src/test/lakehouse/fixtures/governed-rewrite-check.py) with
synthetic rows, a server of its own and a loopback catalog that takes commits. A heap
with the same policies is the reference for every read. Two readers see disjoint rows
and a third sees none.

On the base, A1, A2 and A4 fail since the operation does not exist. A3 and the first
part of A6 pass and have to stay so. The other cases are not written yet. Until the
operation exists the fixture runs by hand, with `--expect-red A1,A2,A4`.

| # | Criterion |
|---|---|
| A1 | With any control missing, or a wrong, expired or revoked grant: refused without an object request |
| A2 | The maintainer gets no row, needs no right on the table, and no receipt or error names a path or a value |
| A3 | `rewrite_data_files`, the file list and table health still refuse the table |
| A4 | After each strategy every reader sees the rows and counts of the heap. Files of both sorts are in order. Staged rows are unchanged |
| A5 | An open cursor, an open transaction and a new one agree with the heap while a rewrite publishes. No scan mixes cuts |
| A6 | A `replace` of another writer, and with an open intent one with a false digest or a changed manifest list, are an invalid proof. The maintainer cannot record an intent |
| A7 | A crash at every request and on both sides of each local commit: readers keep working throughout, and the same call ends in one child |
| A8 | A lost reply is `40003` and then `replayed`. A moved source is `40001` |
| A9 | A missing file after a rewrite is `LD001` and no rows, also if its range cannot match |
| A10 | Rights withdrawn before, during and after a rewrite: `42501`, no new request, `access` changed. Each right in the list, a membership withdrawn between call 1 and the first fetch, one whose commit is paused before others are told, an expired grant and each switch count. A renewed grant and a rewrite leave `access` as it was |
| A11 | Delete by a tombstone that the policy looks up, rewrite, replay of an older event: the row stays hidden, for rows and counts, also from a reader with an `=` of its own in its path |
| A12 | Restore to before and after a rewrite, then replay: the rows of the heap or a refusal, never other rows |
| A13 | A publication and a rewrite in either order, with a stop after each local commit and each request: never both on their way from one parent, none is stuck, no row is lost or doubled. One case lets the rewrite land between preparing an append and recording it. One records both at once, and one under REPEATABLE READ |
| A14 | Update from 0.16 with enrolled tables, each row of the [version table](#versions), and dump and restore across it |
| A15 | A rewrite is killed with its intent open, before and after its request. Without the maintainer, the next publisher settles it and then publishes its rows. Other tables are served meanwhile. The same with the maintainer's grant revoked, expired or its role dropped in between, and with a changed byte in the stored request, which is never sent |
| A16 | With an open intent: the request landed and an append landed on it. It did not land, and another writer moved `main`, or used the number on another branch, or moved `main` and then back, or changed a property more than a minute later, or moved `main` to an older snapshot and expired the parent. Its manifest list is lost. Each ends verified or closed without an operator, and the next append is published. After a schema change it ends the same way, and appends stay refused for the schema, as today |
| A17 | The catalog goes back to the parent of a verified rewrite, and of a verified append: the next append and the next rewrite are published |
| A18 | A standby with paused replay, and a rewrite on the primary: its reads give the rows of the heap at that point, and the newest rows after replay |
| A19 | Another writer's append is in the history: the call is refused before any upload, and works after re-enrollment. A request that lands after a re-enrollment is proved. Re-enrollment is refused at the parent of a rewrite with a published append above it, and at a rewrite whose parent has another child that is a published append |
| A20 | A rewrite of a table with many manifests: settling it takes no more requests than for a table with one |

Each check needs a control that fails without the code it guards.

## Slices

1. This text, and the cases A1 to A4 and A6 as they stand on the base.
2. The edge, in Rust and SQL: A4 to A6 and A18. It changes what a read accepts, so it
   waits for every started review.
3. Authority, the procedure, and the one rule in the publisher: A1 to A3, A13, A15 to A17
   and A19. It changes how sends are recorded, so the publisher's drill runs again.
4. Recovery: A7 to A9.
5. Cut identity: A10, after the consumer agrees.
6. Tombstones, restore and update: A11, A12 and A14. Then the
   [measurements](#measurements).

## Measurements

From one source cut: full sort, tiered sort, binpack and no rewrite, each after churn
in few scopes and in all. Count requests, footer and payload bytes, files and row
groups touched, bytes written for each byte appended, and bytes retained. Take warm
latency and the p95 of four clients on a reserved machine only, with at most three
samples for each arm, against a PostgreSQL heap. Counts and bytes come first. They
need no quiet machine.

## Alternatives

- **A new anchor at the child.** Less reader code. Readers still at the parent need
  the old anchor, and moving an anchor while reads run is not offered.
- **EXECUTE alone as the authority.** It covers every table, does not expire and is
  tied to no credential.
- **The rewrite always gives way.** Taken as far as it is safe, see
  [above](#staged-rows-and-publication). Giving way after its request is sealed would
  let an append be overtaken, and that append would be stuck.
- **Give up an intent after some time.** No time proves that a request will not land.
  The table's sequence number does.
- **At most one recorded child for each parent, for all time.** It would block a table
  whose catalog was restored to an older point.
- **An operator who closes an intent that the catalog refuses.** An ordinary property
  change would stop publication until somebody looks. The fence needs nobody.
- **Always the fence, never the request.** Simpler. But a publisher that comes by while
  the maintainer is sending would throw away a finished sort.
- **Attach `access` to the read.** Policies are chosen when a read is planned, before
  the scan is admitted. A right lost in between would go unseen.
- **One transaction.** It leaves a window in which no reader can prove the head.
- **One value for cut and access.** Every rewrite would look like a revocation.
