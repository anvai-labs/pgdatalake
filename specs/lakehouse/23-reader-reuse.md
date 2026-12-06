# 23 — Reader request reuse: statement scope, manifest-length open, validated cross-statement reuse

Status: PROPOSED v1 (2026-12-05). Slice 0 (§2, measure) and slice 1 (§4,
statement scope) are implemented. Slices 2 and 3 (§5–§6) are planned and
land one PR each, behind a GUC that defaults to today's behavior. Amends spec 15 §6.2/§6.3 and spec 21 §6 when
those slices land. Evidence classes follow RULES §10; every claim below names
where it was observed.

## 1. Problem

Every scan open is a full cold walk and nothing is reused, not even between
two scans of the same table inside one SQL statement.

- `CatalogClient::scan_table` runs config, loadTable, metadata and planning
  on every scan, and every scan builds a new catalog HTTP client.
- `plan_snapshot` opens a new storage handle for the manifest list and one
  for each manifest. Every data file open does the same, then one HEAD for its
  length, then two footer ranges.
- `StorageIo::open_inner` builds a new S3 client and mints a fresh `scope_id`
  on every open, and `BlockCache` keys include that id. The existing block
  cache therefore cannot hit across opens. That is deliberate: it is how spec
  21's invariant I1 is enforced, and it stays.
- The manifest already carries `file_size_in_bytes`, used today only to
  validate deletion vectors. `object_store` returns the full object length and
  ETag on every ranged GET; `StorageIo` discards both.
- `lakehouse.origin_stats()` counts object-store operations and no catalog
  request.

On a q9-shaped statement that is 16 catalog GETs, 16 metadata ranges, 47
whole-object GETs and 81 HEADs per execution (spec 21 §5.2.4). The reader
reuses nothing because every object gets a fresh handle, so the fix is to
open fewer handles and to validate before reusing anything across statements.

Iceberg writes a data file, a manifest, a manifest list and each metadata
version under a name it never uses again. Only the catalog pointer moves. A
commit by any engine therefore produces a new pointer, which is a cache miss
by construction. `metadata.json` is the exception the code already names: its
path may be re-served with new content, while manifests, manifest lists and
deletion-vector files are content-unique (`storage.rs`, `fetch_metadata`).

## 2. Slice 0 — measure first (implemented)

No behavior change. A claim about requests needs something to reconcile with,
so this slice adds the counter and the smoke before any optimization.

**Request ledger.** `lakehouse.request_stats()` returns one jsonb object per
backend with `catalog_config_gets`, `catalog_load_table_gets` and
`catalog_list_gets`. The ledger counts the requests the client sends: one
per request once its exchange completes, whatever its status. A request that
got no response is not counted, because a recorder at the wire may never have
seen it. A redirect the client follows is one request, so a catalog that
redirects shows more on the wire than in the ledger. Token-endpoint requests
and commit requests are not counted; beyond the read path the ledger counts
only the listTables request of `IMPORT FOREIGN SCHEMA`.
`lakehouse.request_stats_reset()` moves the diagnostic baseline. Both are
operator functions (extension 1.31). Object-store operations stay in
`lakehouse.origin_stats()`.

**Smoke.** `src/test/lakehouse/fixtures/reader-reuse-smoke.py` serves the REST
catalog and the object store from one in-process loopback origin and records
every request with its method, path, range, status and body size. Each
workload statement runs in one backend with both ledgers reset before it.
The smoke asserts the exact request count per class, the exact result, and
that the product ledgers equal the wire record. It runs on both faces: a
foreign table and an attached managed table. Read-path settings are pinned in
the session so the shape does not move with a default.

| Workload | Statement | Files opened | Manifests |
|---|---|---:|---:|
| W1 short read | `SELECT sum(id)` over a one-file table | 1 | 1 |
| W2 three scans | three-way self-join of a one-file table | 3 | 3 |
| W3 wide scan | `SELECT sum(id)` over a twelve-file table | 12 | 2 |

**Baseline.** Seven samples per workload per face, one backend, emulated
10 ms per request at the origin. Requests are identical across samples and
across runs, so one count is reported. Medians and ranges are client wall time in
milliseconds. Evidence: emulator or fixture for request behavior (in-process
origin), local runtime for SQL results (PostgreSQL 20devel, release build
with assertions, arm64 Darwin). Latency under an emulated delay is
fixture-class and is not a provider claim.
[Receipt](modules/fixtures/reader-reuse-before.json)

| Workload | Face | Requests | Non-data | Median | Min–max | Non-data bytes | Data bytes |
|---|---|---:|---:|---:|---|---:|---:|
| W1 short read | FDW | 9 | 8 | 112.4 | 102.7–120.3 | 3,775 | 1,883 |
| W1 short read | managed | 9 | 8 | 111.7 | 104.1–117.7 | 3,775 | 1,883 |
| W2 three scans | FDW | 27 | 24 | 339.3 | 322.7–353.8 | 11,325 | 5,649 |
| W2 three scans | managed | 27 | 24 | 342.1 | 337.7–366.1 | 11,325 | 5,649 |
| W3 wide scan | FDW | 54 | 42 | 679.9 | 657.4–692.5 | 9,204 | 11,688 |
| W3 wide scan | managed | 54 | 42 | 673.4 | 663.6–724.9 | 9,204 | 11,688 |

What the baseline establishes:

1. **Both faces issue the same requests.** The foreign table and the managed
   table agree on every count and every byte, so one optimization at the
   shared seam serves both.
2. **The request shape is arithmetic.** Per statement with S scans, M
   manifests and F files: S config GETs, S loadTable GETs, S metadata.json
   GETs, S manifest-list GETs, S×M manifest GETs, S×F HEADs and 2×S×F footer
   ranges, then the data ranges. The smoke asserts these formulas.
3. **A short read is request-bound.** Eight of its nine requests and twice
   its payload in bytes carry no row data.
4. **Latency scales with request count.** With 10 ms emulated per request
   the median divided by the request count is 12.4–12.7 ms on all six
   workloads; the remainder is loopback fixture overhead. Requests are
   issued one after another, so a removed request removes its round trip.

The product ledgers equal the wire record on every workload, against an
origin that does not redirect: `request_stats` equals the catalog requests by
kind, `whole_gets` equals the metadata objects, and `head_gets` and
`range_gets` equal the object-store requests.

## 3. Invariants (binding on every slice)

Spec 21's invariants carry over unchanged: I1 (a storage handle's first read
reaches the provider and receives its access decision), I2 (reuse never
alters plans, rows or results; digests are identical across settings), I3
(every performance claim carries the counters and the paired protocol) and
I4 (every reuse behavior is behind a GUC that defaults to today's behavior).

Three rules make the reuse tiers satisfy them:

- **R1 — a shared handle only removes re-reads.** A key or range not yet
  read in the handle's context is always a cache miss and always reaches the
  provider. Sharing one handle inside a statement removes no provider
  decision for an object that statement has not read.
- **R2 — a scope serves only its statement, and only while that statement
  runs.** It is entered before the previous `ExecutorStart` hook and left
  after the previous `ExecutorEnd` hook, with pop-on-error and an abort
  callback. The core joins only a scope the host is running. A scan opened
  at any other time gets an implicit per-call scope.
- **R3 — cross-statement reuse validates before it serves.** The catalog
  pointer is re-read every statement. A conditional GET decides whether cached
  bytes may be reused. A refusal fails closed.

## 4. Slice 1 — statement scope (implemented)

GUC `lakehouse.reuse_scope`: `off` (default) or `statement`. It is read
when a statement starts; a statement that started with it off never shares,
whatever a function does to the setting meanwhile.

**What a statement shares.** With the setting on, all scans of one table
inside one statement share one observation: one `loadTable`, one metadata and
manifest fetch, and one storage handle. The handle is one object-store client
and one `scope_id`, so the existing `BlockCache` serves what the statement
already read whenever a later scan reads it again; there is no new cache.
Scans through one catalog endpoint, warehouse and token share its config
response and its HTTP client. A write session takes that client too and
always asks the catalog afresh. A selector (`FOR … AS OF`) resolves inside
the observation.

With the setting off nothing is shared: every scan walks, and every object
opens a handle of its own, as before.

**How long, and who may use it.** The host enters the scope before the
executor starts, marks it running while it runs the executor (its start and
each `ExecutorRun`), and leaves it when the executor ends (`reader_scope.c`,
compiled into both faces). The core joins only a running scope. Every scan a
statement opens while it runs is its own. A cursor's scope stays from DECLARE
to CLOSE, but between its fetches the cursor is not running: a scan opened
then, by ANALYZE, a planner estimate, the truncate proof at `PRE_COMMIT` or
another statement, joins nothing it did not read. The core gives it a scope
of its own, which ends with the call that opened it, and what it observes
stays out of the cursor's scope. A caller does not say where it runs, so a
new one is held by the same rule.

Running is an order, not a place on the stack: the statement the host took
up last is the one executing, wherever its scope sits. A cursor can be
fetched for the first time from inside a later statement, by a function that
runs `FETCH`; the cursor's scan then opens in the cursor's own scope, and the
statement around it keeps its observation.

PostgreSQL skips a failed statement's executor shutdown, so a statement that
failed inside a savepoint would never reach that end: the host remembers each
scope with its subtransaction, and the subtransaction abort callback ends
every scope entered in the aborted part. An abort, a commit and a prepare end
every scope. Each ends with its own statement and no other: closing one
cursor leaves the scopes of the cursors opened above it and below it.

Every executor statement has a scope of its own while it runs, sharing or
not, so a scan always joins the statement that opens it, and a statement
that started with the setting off reaches no scope below its own.

`lakehouse.request_stats()` reports `read_scopes`, the live scopes whose
statement is not running. Between statements it is the number of cursors the
transaction holds open; anything else is a scope that outlived its statement.
Whatever reads it sees the same number. The reading statement's own scope is
running, and a `DO` block, which is no executor statement, has none.

**What is bound.** An observation belongs to one catalog endpoint, warehouse
and bearer token, one set of storage credentials (endpoint, region, access
key, secret) and one `namespace.table`. The parts are hashed; only the
digest is kept. Two scans share only if they present the same catalog token
and the same storage credentials. To the catalog and the store that is one
principal, whichever PostgreSQL logins present it. A client whose token comes
from a token provider shares nothing.

**Seam.** A `ReadAuthority` travels with the prepared plan and is passed
explicitly: per-open or the statement's handle. With the setting on, objects
in the statement's bucket are read through clones of that handle; anything
else opens as before. The length probe (HEAD) is still sent on every file
open. Bound and scoped reads keep per-open handles, and the managed cut's
authorization flow is not touched. A parallel worker is a process of its own
with scopes of its own; nothing crosses from the leader.

**What changes for rows.** Inside a statement every scan of a table now
observes one snapshot. Before, a commit by another engine between two scans
of one statement could be seen by the later scan and not by the earlier one.
Across statements nothing changes: the first scan of each statement observes
the catalog afresh, and nothing that runs between a cursor's fetches changes
what the cursor reads.

**Measured.** Same drill, same origin, the reuse setting the only
difference. The two settings were measured in pairs in one backend, which
arm goes first alternating, 7 pairs, 10 ms emulated per request, FDW face
(the managed face's medians are within 8 ms of these). Requests are
identical on both faces and across pairs, and so are the results. Latency is
client wall time in milliseconds. Evidence: emulator or fixture for request
behavior; local runtime for SQL results.
[Paired receipt](modules/fixtures/reader-reuse-scope-paired.json)

| Workload | Requests off | Requests on | Median off, ms (min–max) | Median on, ms (min–max) |
|---|---:|---:|---|---|
| W1 short read, one scan | 9 | 9 | 116.6 (112.9–125.1) | 116.9 (113.6–119.0) |
| W2 three scans of one table | 27 | 11 | 348.8 (333.9–363.0) | 141.4 (136.3–150.5) |
| W3 twelve-file scan, one scan | 54 | 54 | 691.3 (666.9–705.5) | 695.1 (680.1–724.3) |
| W8 function and two subqueries | 27 | 19 | 350.4 (333.9–362.5) | 247.6 (231.9–254.2) |
| W9 two warehouses, two scans | 18 | 18 | 229.3 (221.4–238.0) | 227.3 (226.8–247.9) |

What this establishes:

1. **A statement reads each object once.** In W2 the second and third scan
   stay off the catalog and read their file through the statement's handle:
   16 fewer requests, and the three scans' identical ranges are fetched once.
2. **Latency follows requests.** W2 drops about 60% of its median and W8
   about 30%: each request removed takes its round trip with it, about 13 ms
   here, the emulated 10 and the loopback's own. W1, W3 and W9, which share
   nothing and issue identical requests, moved by at most 0.9% in the
   receipt, and by up to 5% across the three runs this receipt took on a
   machine that carried an unrelated build's load: that is this fixture's
   noise band.
3. **Two warehouses stay apart.** W9 reads one table in each of two
   warehouses behind one catalog endpoint and token, and each is asked.
4. **Nothing leaks past a statement, and nothing joins a cursor.** After
   another engine's commit, a statement returns the committed rows and makes
   a full walk. A statement that failed inside a savepoint, and a planner
   estimate that failed on an unreachable catalog or an unknown table, leave
   no scope behind, checked inside the transaction. With a cursor open on
   either face, ANALYZE of either face walks the catalog and reads the
   committed rows, and a planner estimate walks. A foreign-table cursor
   returns the rows of the snapshot it was declared on; a managed cursor,
   which opens its scan at its first fetch, keeps the snapshot of that fetch.
   The count reads one from a `DO` block, and seventy open cursors keep
   seventy scopes until each is closed.
5. **A nested statement is separate.** In W8 the function's query makes its
   own walk. A managed cursor fetched for the first time from inside a later
   statement makes its own walk as well: two scans of one table, two walks.
6. **A single-scan statement is unchanged.** There is nothing for it to
   share, and every HEAD remains: that is slice 2.

## 5. Slice 2 — manifest-length open (planned)

**Not implemented.** GUC `lakehouse.skip_file_head`, default `off`.

The opener takes `file_size_in_bytes` from the manifest and skips the HEAD.
The first ranged read returns the true object length; a length that differs
from the manifest is a loud error, the law the deletion-vector reader already
applies, never a fallback. Expected: W3 drops from 54 requests to 42.

## 6. Slice 3 — cross-statement reuse (planned)

**Not implemented.** GUC `lakehouse.reuse_metadata`, `off` (default),
`validate` or `root`; `lakehouse.reuse_max_bytes`.

A bounded per-backend store keeps metadata bytes with their ETag, keyed by
storage-authority fingerprint, bucket and key.

- `validate`: each statement's first read of a cached object is a one-byte
  conditional GET. 304 reuses, 206 refetches and replaces, 403 and 401 fail
  closed and discard, 404 discards and raises not-found. A full body to a
  ranged probe means the provider is unqualified: plain fetch, never fill.
  This cuts bytes and parse time, not request count.
- `root` (opt-in, needs a sign-off as an I1 amendment): one probe per table per
  statement on `metadata.json`; the content-unique objects it names are then
  served without requests. This is the mode that cuts request count for a
  repeated single-scan statement.

The ordered qualification of spec 21 §6.3 is written first in `validate` mode:
revocation between statements, single-object denial, sibling root, replacement
after validation.

## 7. Not in this spec

Data-byte reuse across statements (spec 21 Slice D; the store and validator in
§6 are its base), a disk or cross-backend cache, caching catalog credentials
across statements, fetching manifests concurrently, and a transaction-wide
observation under REPEATABLE READ.

## 8. Evidence index

- Baseline, slice 0: [reader-reuse-before.json](modules/fixtures/reader-reuse-before.json)
- Slice 1, statement scope: [paired receipt](modules/fixtures/reader-reuse-scope-paired.json)
- Slice 2: pending.
- Slice 3: pending.
