# 23 — Reader request reuse: statement scope, manifest-length open, validated cross-statement reuse

[Parquet descriptor reuse](modules/21b-parquet-metadata.md#generation-contract)
inherits the data object's proof. A footer is part of that object.
The metadata validation age for Iceberg files cannot authorize it.

Status: v1 (2026-12-05), implemented in part as of 2026-12-08. Slices 0
(§2, measure), 1 (§4, statement scope) and 2 (§5, manifest-length open) are
implemented, and their two settings are on by default since 2026-12-06
(§9). Slice 3 (§6) has its `validate` mode implemented, behind a GUC that
now defaults to `auto` for PostgreSQL. The `root` mode remains planned. Slices 1 and 2
amend spec 15 §6.2 and spec 09 (reader statement scope); slice 3 amends
spec 15 §6.3, spec 09 and spec 21 §6. Evidence classes follow RULES §10;
every claim below names where it was observed.

## Bounded reuse and release acknowledgments · 2026-12-29

- The byte and metadata stores share an ordered eviction index. Each
  retained key has one position. Handle teardown removes only its own
  keys. A hit copies bytes after releasing the mutex. The last holder
  enqueues the retention receipt even when the cache was destroyed first.
  The byte settings still limit payload. Track host and index overhead
  separately when sizing the process.
- The owner accepts the first release ID and up to 15 following IDs
  within the existing 512-byte request header. It authenticates the peer
  once and checks each ID under the same generation and epoch. A completed
  release, completed replay or wrong holder is terminal for that ID. Stop
  at a retry. The client retires only the acknowledged prefix. An older
  owner can acknowledge just the first ID. A lost reply retires nothing.
  The queue remains visible while the exchange runs.
- For a pinned local demand up to 8 MiB with one missing interval in RAM,
  try that interval on disk and then conditionally at the provider. A
  validated reply can fill the gap. Multiple gaps or insufficient
  [execution credit](modules/21a-instance-ranges.md) for the temporary
  response fall back to one full read. No partial delivery is possible. Full cold coverage is checked
  before opening files, and each served span is verified in full.
- Each 256-entry configuration and table-answer cache removes expired
  entries on pressure, then the least recently used live entry if needed.
  A hit changes recency alone. It cannot extend validity, bypass a grant
  check or carry a result into another authority.
- PostgreSQL schema import filters and deduplicates the completed listing
  before loading metadata. It uses `lakehouse.catalog_concurrency` and a
  separate scoped transport with redirects, automatic retries and proxies
  disabled. The backend polls for interruption during table loads, consumes
  replies in listing order and drops the outstanding work on failure.
  The procedure does not share the planning cycle's ordinary client.

## Cold identity · 2026-12-14

Apply the [generation gate](modules/06e-lake-io-transition.md#generation-evidence)
to all new sharing profiles. The existing unbound cold path learns a
validator from the first payload. [Owner loss](modules/fixtures/lake-io-switch/README.md)
shows why the immutable-source premise must survive eviction. Keep
[scoped admission](#scoped-range-admission) proposed. Do not change the
meaning of a v1 pin or broaden active profiles through a cache setting.

The [21c proposal](modules/21c-range-payloads.md#open-and-delivery)
preserves this cold path. Independent accesses can only compare
allocations after both reads. A physical match can never create a
validation record or renew one. Existing failure fences still apply.

### Recorded S3 data validators

**2026-12-14 · Rust and embedded hosts.** For [02d](modules/02d-embedded-published-reader.md)
recorded main snapshots, a trusted host can supply
[`S3DataValidators`](../../src/backend/access/lakehouse/core/pgdatalake-core/src/published_reader/run.rs)
separately from the v1 run record. The host authenticates this evidence
from the publication independently of the current objects. It binds the
enrollment to the intended catalog route, rotates its generation on route
or grant change and separates owners by principal. Use only providers
guaranteeing strong conditional range reads and distinct validators for
different representations. The reader checks syntax and equality. An
ETag alone provides no cryptographic proof of content or publisher.

1. Require REST or an identified native catalog, a live direct grant,
   matching installation, authority, profile, binding ID, generation,
   storage endpoint and signing region. Check table UUID, snapshot, schema
   and manifest-list SHA-256 against the verified assignment.
2. Require a map keyed by full Iceberg data URI with a quoted S3-style
   validator for every live Parquet task before pruning. Require a
   one-to-one match regardless of manifest order. Duplicate task URIs,
   spare keys and missing keys fail before committing inventory reuse.
   Compare ordered inputs directly with the sorted map. For other orders,
   budget a temporary vector of borrowed paths (two machine words per
   task) for the comparison. Preserve scan order. Budget the map
   separately from retained Arrow batches and cached ranges. Metadata,
   manifests and deletes still rely on the immutable-source contract.
3. Bind a private lease to each opened task, even with no owner, disabled
   retention or a full admission table. Refuse an unavailable declared
   length or scope. Keep validated ranges in a distinct namespace.
   A matching warm candidate uses a live conditional probe unless its host
   supplies the [bounded validation grant](#host-validation-max-age).
   A cold read goes straight to the demanded range with `If-Match`, even
   if another opener fills it meanwhile. Check each provider miss for one
   unambiguous 206, exact span, total length, body length and expected tag.
   A mismatch fails the read. Never retry against current bytes.

[Local controls](modules/fixtures/lake-io-switch/data-validators.md)
cover the mechanism. Existing opens without evidence retain their source
assumptions. The installed [Python Glue adapter](modules/fixtures/lake-io-switch/python-wheel.md#recovering-a-glue-winner)
can opt in with an enrolled policy and a sidecar. ProximaDB's
[embedded reader](https://github.com/anvai-labs/proximaDB/tree/6cf0f1f11a4b5d7d19d89211dd6d36014a43e022/integrations/anvai-reader)
accepts a trusted typed map. SQL defaults are unchanged. A host
cannot rely on this mechanism for a switch until it can recover the
trusted mapping and refuse its absence across retries and rollback.

**2026-12-29 · Recorded Rust opens.** Supplying a validator map
requires a compatible route even when the host sets no separate
limits on the map. Keep the v1 assignment, cancellation and live
grant checks first. Then refuse a directory or a native S3 catalog
without a resolver identity with `Unsupported`. Do this before taking
a stream slot, acquiring a directory, resolving metadata or reading
objects. The presence of a map selects this check even if it has no
files. Opens with neither a map nor a requirement keep their existing
route options. A compatible route still needs the publication and
inventory checks above.

### Required evidence and admission limits · 2026-12-14

A retry may recover the assignment and lose the separate validator map.
A host that requires verified data generations must select that policy
from trusted enrollment **on every attempt**, independently of whether
the map arrived. Set `RunReadOptions::require_data_validators` with
`S3DataValidatorLimits` and supply recovered evidence separately with
`with_data_validators`. Builder order has no effect. Preserve the existing
optional behavior for hosts that rely on enforced immutability. Never
retry a refusal by dropping this requirement.

* Check assignment, cancellation and live grant first. Before resolving
  metadata, opening a directory or consulting inventory, require REST or
  identified native S3. Unsupported routes and exceeded limits yield
  `Unsupported`. Absent required evidence yields `BindingChanged`.
  Do not expose object names or tags in errors.
* Count map entries against `max_files`. Charge `max_string_bytes` for
  owned UTF-8 **capacities** of installation, authority, profile, binding
  ID, storage endpoint, signing region, manifest-list digest and every
  URI and tag. Subtract from remaining bytes with checked arithmetic.
  Equality fits. Zero files allows an empty map, whose identity strings
  still count. Require exact coverage of the unpruned live inventory.
  A valid empty map and missing evidence are different states.
* The file count bounds tree cardinality and the unsorted comparison
  requests at most `max_files` borrowed string slices. It does not
  bound the cost of planning a malformed manifest. The string budget
  excludes tree nodes, fixed fields and allocator overhead. It is an
  admission check on owned evidence, independent of cache and Arrow
  budgets. The host must also bound the authenticated input and its
  decoding before constructing the map and charge concurrent attempts.

These limits apply to one Rust open. The host still owns authentication,
policy persistence, route rotation and immutable metadata and deletes.
No new provider or consumer is qualified by this option.

### Recovering recorded S3 evidence · 2026-12-14

A Rust host can persist the validator map in a separate, deterministic
sidecar. This opt-in codec keeps the assignment v1 bytes stable and
leaves storage, authentication and rollback protection with the host.

```text
publisher -> trusted evidence -> encode_sidecar -> durable sidecar
                                      |
                                      +-> digest in trusted winning record
restart -> winning record + enrolled limits + sidecar -> recover_sidecar
        -> required open -> live grant + publication + inventory -> ranges
```

1. Validate the publication source first. Persist the bytes durably before
   committing their SHA-256 with the winning run, alias, principal, route,
   grant generation and required policy in an independently authenticated
   store. Losing writers cannot update that reference. A crash before the
   commit can leave unreferenced bytes. Never pick the latest sidecar or
   accept a digest supplied alongside it. A hash alone cannot establish
   who published the map or prevent rollback of the trusted record.
2. Recover that exact reference and policy on every restart. Bound the
   transfer using `S3DataValidatorLimits::max_sidecar_bytes()` and reject
   overflow, including trailing bytes beyond a valid prefix. Charge the
   host input buffer separately. Check length before hashing and verify
   the digest before parsing. Reject bad framing, invalid UTF-8, duplicate
   or unordered keys and any suffix. Limit file count before inserting
   entries and charge strings before copying. No allocation proportional
   to an unchecked length or count. Fail closed on any recovery error.
3. Run the existing required admission and open checks. Recovery establishes
   structural integrity relative to the supplied digest. It cannot validate
   an enrollment, tag syntax, coverage or live permission. Keep those
   checks at open even after successful recovery. Hosts with existing
   authenticated stores may still construct the same typed proof directly.

**Sidecar v1.** SHA-256 covers the exact bytes including the ASCII prefix
`anvai-lake-io/s3-data-validators/v1` and one NUL byte. Integers use
network byte order. Text is a u64 byte length followed by unmodified UTF-8.
Encode seven texts in order (installation, authority, profile, binding ID,
storage endpoint, signing region, manifest-list SHA-256), generation i64,
table UUID (16 bytes in network order), snapshot i64, schema i32, count
u64 and that many pairs of URI and tag texts in strictly ascending URI
byte order. The wire limit is prefix length including NUL plus 100 bytes
of fixed fields and lengths, 16 bytes per permitted file and the string
budget, saturated at the addressable size. Tree and allocator overhead
remain separate. A valid empty map still carries the full identity.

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
operator functions (extension 1.31) and are per-backend (counting catalog and
validator requests only, not S3 data reads). Object-store operations stay in
`lakehouse.origin_stats()` (per-backend) and, for instance-wide parallel
accounting across Gather workers and sessions, in `lakehouse.server_origin_stats()`
/ `lakehouse.server_origin_stats_reset()` (extension 1.36, operator functions
backed by a named DSM segment that accumulates each backend's monotonic
`StorageIo` lifetime deltas on scan end, statement end, transaction end,
process exit, and before snapshots/resets).

**Smoke.** `src/test/lakehouse/fixtures/reader-reuse-smoke.py` serves the REST
catalog and the object store from one in-process loopback origin and records
every request with its method, path, range, status and body size. Each
workload statement runs in one backend with both ledgers reset before it.
The smoke asserts the exact request count per class, the exact result, and
that the product ledgers equal the wire record. It runs on both faces: a
foreign table and an attached managed table. Read-path settings are pinned in
the session so the shape does not move with a default.

Besides the workloads, a trivial `SELECT count(*)` runs on both faces at the
head of three tables (the one-file, the twelve-file and a two-snapshot table)
and at a pin of the last (200 rows at snapshot 1, 100 more at the head). The foreign table answers from the manifests and opens no data file;
the managed table runs the ordinary aggregate, so it must return the rows a
scan returns with a scan's requests. An answer with no request behind it
cannot be reconciled, and was the defect this check was written for
([the ledger is the table only for a delta-only scan](modules/03-managed-visibility.md#the-ledger-is-the-table-only-for-a-delta-only-scan)).

| Workload | Statement | Files opened | Manifests |
|---|---|---:|---:|
| W1 short read | `SELECT sum(id)` over a one-file table | 1 | 1 |
| W2 three scans | three-way self-join of a one-file table | 3 | 3 |
| W3 wide scan | `SELECT sum(id)` over a twelve-file table | 12 | 2 |

*(Receipts in this spec that record seven pairs or samples predate RULES §10;
the reader-reuse fixtures now record at most three per arm, so a replay at
three reproduces the request ledgers but not the sample count.)*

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
The two settings of slices 1 and 2 left that default by the owner's decision
(§9; spec 21's Superseded section has the entry), and so did
`lakehouse.cache_catalog_config` on 2026-12-17 (§4, §9; a second entry
there), and so did `lakehouse.catalog_table_ttl_sec` on 2026-12-22 ([§4](#table-answers-across-statements--2026-12-22); a third entry there). The last alters rows, and so departs from I2 as well, for that one setting and by the same decision: a plain `SELECT` within the age does not see another engine's commit, and nothing else is altered ([§4](#table-answers-across-statements--2026-12-22), "A kept answer serves a plain `SELECT` only"). `lakehouse.metadata_validation_ttl_sec` left it for table metadata on 2026-12-24, by the owner's decision of 2026-12-22, and departs from I1 for those objects within the age ([§6](#checks-that-count-for-a-while--2026-12-24)). I4 binds every later setting. `lakehouse.parquet_validation_ttl_sec` (2026-12-27) follows it: off by default, and where a superuser turns it on it departs from I1 for data files within the age ([§6](#checks-of-data-files-that-count-for-a-while--2026-12-27)).

Three rules make the reuse tiers satisfy them:

- **R1 — a shared handle only removes re-reads.** A key or range not yet
  read in the handle's context is always a cache miss and always reaches the
  provider, except a manifest or a uniquely named `metadata.json` whose
  earlier check still counts ([§6](#checks-that-count-for-a-while--2026-12-24)),
  and a data file under the setting of [§6](#checks-of-data-files-that-count-for-a-while--2026-12-27).
  Sharing one handle inside a statement removes no provider
  decision for an object that statement has not read.
- **R2 — a scope serves only its statement, and only while that statement
  runs.** It is entered before the previous `ExecutorStart` hook and left
  after the previous `ExecutorEnd` hook, with pop-on-error and an abort
  callback. The core joins only a scope the host is running. A scan opened
  at any other time gets an implicit per-call scope.
- **R3 — cross-statement reuse validates before it serves.** The catalog
  pointer is re-read every statement, except where the backend keeps the
  table's answer within `lakehouse.catalog_table_ttl_sec` and no commit of this
  instance has been sent since ([§4](#table-answers-across-statements--2026-12-22)).
  A conditional GET decides whether cached bytes may be reused; for a
  uniquely named `metadata.json` and manifests one sent within
  `lakehouse.metadata_validation_ttl_sec` may decide it ([§6](#checks-that-count-for-a-while--2026-12-24)),
  and for a data file one sent within `lakehouse.parquet_validation_ttl_sec`, off
  by default ([§6](#checks-of-data-files-that-count-for-a-while--2026-12-27)).
  A refusal fails closed.

## 4. Slice 1 — statement scope (implemented)

GUC `lakehouse.reuse_scope`: `off` or `statement`, `statement` by default
since 2026-12-06 (§9). It is read when a statement starts; a statement that
started with it off shares only its table answers (below), whatever a function
does to the setting meanwhile.

**What a statement shares.** With the setting on, all scans of one table
inside one statement share one observation: one `loadTable`, one metadata and
manifest fetch, and one storage handle. The handle is one object-store client
and one `scope_id`, so the existing `BlockCache` serves what the statement
already read whenever a later scan reads it again; there is no new cache.
Scans through one catalog endpoint, warehouse and token share its config
response and its HTTP client. (Since 2026-12-17 the walks of one planning
cycle share it too, and with a positive `lakehouse.catalog_config_ttl_sec` the statements
of one backend: [below](#the-catalogs-configuration-across-planning-and-statements--2026-12-17).) A write session takes that client too and
always asks the catalog afresh. A selector (`FOR … AS OF`) resolves inside
the observation.

**One snapshot for each table, in both modes (2027-01-01).** With the setting
off a statement keeps one thing for each table a scan of it has read: the
catalog's answer, that is the metadata pointer and the storage options merged
for it. A later scan of the table in that statement asks the catalog nothing
and reads the metadata again at that pointer. So it reads the snapshot the
first scan did, though another session commits in between. Nothing else is
shared: every scan reads the metadata and the manifests itself, and every object
opens a handle of its own. Before, every scan asked the catalog, and two scans
of one table in one statement could read two snapshots.

* The answer is bound like an observation ("What is bound"), and it ends with
  the statement. The next statement asks again. So does a statement that runs
  inside this one, as in a function, and one that runs between two fetches of a
  cursor: with the setting on they ask for themselves too. A scan of the cursor
  itself that opens at a later fetch takes the cursor's answer.
* A command that a function runs, such as `COPY`, `ANALYZE` or `ALTER TABLE ...
  ADD CHECK`, is no part of the statement that called the function, in both
  modes. It reads the table as it is then, as it would outside a function.
  (Before, with the setting on, a second `COPY` in one function wrote the rows of
  the first.) `ANALYZE` of a foreign table asks twice, for the size and for the
  sample, and may see two snapshots, as it does outside a function. A function
  that reads a table without a query, called in an expression, is part of the
  statement around it.
* It is kept once the metadata at its pointer has been read. A refusal, or a
  pointer that cannot be read, leaves nothing. If the metadata is removed after
  that, a later scan of the statement fails. It does not take another
  snapshot. A kept observation holds the metadata and is not affected.
* Two principals are two reads: a table, and a view of it whose owner has
  another user mapping, may still show two snapshots in one statement, in both
  modes.
* Planning is not part of it. With the setting off the planner's own walk and
  the statement may see two answers. The plan reads at execution what the
  statement finds, as a cached plan does.
* With the setting on, a statement keeps at most 256 observations. For a table
  beyond them it keeps the answer alone, in the same way.
* The answers have no limit of their own, because the reads would be wrong past
  it. One is the pointer and the storage options, some hundred bytes for each
  table and principal the statement has read.
* Parallel workers ask nothing. They read the plan the leader made.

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
explicitly: per-open, the statement's handle, or a bound scan's own handle.
With the setting on, objects in the statement's bucket are read through
clones of that handle; anything else opens as before. The length probe (HEAD)
is sent on every file open unless the manifest-length open is on too (§5).
A bound scan keeps its own metadata admission. Its plan carries one
handle from the manifest list onwards when sharing is enabled.
The scan takes the setting when it is prepared from the statement running
now (R2), or, with no statement running, as the setting is then: a scan
prepared between a cursor's fetches shares within itself only and takes
nothing from the cursor. The managed cut's authorization flow is not
touched. A parallel worker is a process of its own with scopes of its own:
it runs the leader's exported plan, but no handle and no statement scope
crosses from the leader.

**Bound scans of one pinned table (2026-12-12).** Two admitted S3 scans
in the same running statement may clone one handle for the same table UUID,
snapshot ID, approved root and connection. The connection digest includes
the bucket, endpoint, region, access key, secret and addressing style. The
encoding records presence and byte lengths so empty fields and field
boundaries are unambiguous. Bound and ordinary handles occupy separate key
domains in the same 256-entry statement map. A full map still serves hits.
An additional key gets a private handle. Metered roots always use a private
handle. The check on the manifest list URI precedes even a hit.
[Module 06b](modules/06b-scoped-read-handoff.md#one-handle-per-scoped-scan-under-the-statement-scope-2026-12-05)
defines the per-open checks and the limits on request savings.

**What changes for rows.** Inside a statement every scan of a table now
observes one snapshot. Before, a commit by another engine between two scans
of one statement could be seen by the later scan and not by the earlier one.
Across statements nothing changes: the first scan of each statement observes
the table afresh (its metadata and manifests, and the catalog's answer:
since 2026-12-17 the configuration response may be the backend's, and
since 2026-12-18 the load-table answer may be the one the statement's own
planning cycle received in the same client message, moments before or, for
a scan that opens at its first fetch, earlier; and since 2026-12-22 the
load-table answer may be one the backend kept within
`lakehouse.catalog_table_ttl_sec`, "Table answers across statements"; see below;
and since 2026-12-24 stored metadata may be served by a check made within
`lakehouse.metadata_validation_ttl_sec`, [§6](#checks-that-count-for-a-while--2026-12-24)), and nothing that
runs between a cursor's fetches changes what the cursor reads.

**Measured.** Same drill, same origin, the reuse setting the only
difference. The two settings were measured in pairs in one backend, which
arm goes first alternating, 7 pairs, 10 ms emulated per request, FDW face
(the managed face's medians are within 5 ms of these). Requests are
identical on both faces and across pairs, and so are the results. Latency is
client wall time in milliseconds. Evidence: emulator or fixture for request
behavior; local runtime for SQL results.
[Paired receipt](modules/fixtures/reader-reuse-scope-paired.json)

| Workload | Requests off | Requests on | Median off, ms (min–max) | Median on, ms (min–max) |
|---|---:|---:|---|---|
| W1 short read, one scan | 9 | 9 | 113.6 (111.1–130.1) | 109.9 (107.4–118.1) |
| W2 three scans of one table | 27 | 11 | 328.2 (323.9–338.8) | 134.4 (133.5–138.8) |
| W3 twelve-file scan, one scan | 54 | 54 | 668.9 (654.5–689.3) | 657.8 (657.1–668.0) |
| W8 function and two subqueries | 27 | 19 | 333.0 (327.2–359.3) | 235.1 (232.5–236.5) |
| W9 two warehouses, two scans | 18 | 18 | 221.0 (214.2–225.4) | 221.4 (218.3–228.5) |

What this establishes:

1. **A statement reads each object once.** In W2 the second and third scan
   stay off the catalog and read their file through the statement's handle:
   16 fewer requests, and the three scans' identical ranges are fetched once.
2. **Latency follows requests.** W2 drops about 60% of its median and W8
   about 30%: each request removed takes its round trip with it, about 12 ms
   here, the emulated 10 and the loopback's own. W1, W3 and W9, which share
   nothing and issue identical requests, moved by at most 3.2% in the
   receipt, taken while an unrelated build loaded the machine: that is this
   fixture's noise band under load.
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

### The catalog's configuration across planning and statements · 2026-12-17

Two things above are widened, and nothing else is.

**Inside one planning cycle.** The host opens a planning scope when a
planning cycle of the default statistics source begins and closes it when
the cycle ends, on error too (`fdw_stats.c`, `lakehouse_stats_planner`). The
table walks the planner makes with no statement running — the statistics
heads of `dynamic` — take from it the configuration response the first of
them fetched. A cycle nested in another (the planning of a query inside
a function the planner evaluates) shares the outer cycle's scope, as it
shares its statistics memo. A plan over T tables costs one configuration
request and T load-table requests; before it cost T of each. The scope
holds configurations and, since 2026-12-18, the load-table answers its
walks received: no table observation and no storage handle enters it, and
of it only those answers survive the cycle, for the statement that runs
its plan (below). No executor finds the scope itself,
including one a planner runs while it evaluates a function: a running
statement takes only its own scope's configuration. With
`lakehouse.reuse_scope = off` it shares nothing, as a scan outside the
executor shares nothing.

**Across the statements of one backend.** `lakehouse.catalog_config_ttl_sec`
(`USERSET`, default 600 seconds) lets a backend keep each catalog's configuration
response — for one catalog endpoint, warehouse and bearer token — from one
statement to the next. A walk that finds no configuration in its
statement's scope or its planning cycle's takes what the backend learned
instead of asking: the first statement of a backend asks once, later
statements of that backend do not. The memory is the backend's own: no
other backend, and no parallel worker, reads it. Changing the age empties it. Zero disables retention. What a statement does for itself is unchanged: its
first scan of a table loads the table (or takes the answer its own
planning cycle received, or one the backend kept, below) and reads the metadata and the manifests
through its own handle, afresh but for what an earlier check covers ("What
changes for rows" above).

A kept answer can go stale, and two rules bound that. A load-table request
that fails drops what the backend kept. When it failed under a
configuration the walk did not ask for itself — kept by the backend or lent
by the statement or the planning cycle — and the catalog answered that it
does not know the route (404), the walk asks for the configuration again
and loads once more: a catalog that moved its route (a warehouse recreated
under a new prefix, or no prefix) is followed at once when the catalog
answers the old route with 404, and a table the
catalog no longer knows costs that walk one configuration and one more
load-table request before it fails as before, with the catalog's first
answer if the second configuration request fails. A refusal, a timeout and
a failing catalog are not retried: asking again would double the wait the
statement cannot cancel (module 06d), and they cost what they cost before.
A catalog that answers an unknown route prefix with another status (400,
403) is not followed: the walk fails, the backend's copy is dropped, and
the next statement asks afresh; under `dynamic` the planning walk fails
open (module 06d) and the executor's walk then asks for itself. A fresh answer
sets the client's route prefix, also to none. A change of the catalog's
storage settings (`s3.endpoint`, `s3.region`, path style) shows in no
load-table answer, so a kept configuration is used for ten minutes at
most (`config_cache.rs`, `MAX_AGE`); until it expires, reads under the old
settings fail and reconnecting or changing the setting picks up the new
ones. A configuration that carries storage keys (`s3.access-key-id`,
`s3.secret-access-key`, `s3.session-token`) is never kept: a catalog that
vends credentials ends their life on its own schedule, and the client does
not read `s3.expiration`. The key is the client's statement key, so another
token, warehouse or endpoint never finds an entry. A client made with a
token provider shares nothing, here as everywhere. With the setting off
every walk that finds no configuration in a scope asks, as before. The baseline
formula of §2 (S configuration and S load-table requests per statement) was that
shape until 2027-01-01. Since then a statement with `reuse_scope` off asks once
for each table, and each of its S scans still makes the other requests of the
formula ([above](#4-slice-1--statement-scope-implemented)). The smoke pins it
(`SETTINGS`).

**Measured** (2026-12-17, [receipt](modules/fixtures/catalog-request-budget-2026-12-17.json), `scripts/perf/catalog_request_budget.py`). 7 TPC-DS queries (q4, q14, q72 and q96 at SF10; q4, q68 and q73 at SF1, every one returning rows), one backend per scale, default settings, EXPLAIN and then three executions each, tip `19aab52b86e` against this change, the change's arm first. Planning alone: 44 configuration and 44 load-table requests before, 2 and 44 after (the first plan of each backend asks once). The 21 executions, their own planning included: 153 configuration and 264 load-table requests before, 0 and 264 after. A statement over T tables went from T + 1 configuration and 2T load-table requests to none and 2T. The times, three samples per arm, were not tested for a change; the medians lie within or next to the other arm's range: this catalog answers in milliseconds, so the change is in requests, which a remote or metered catalog charges for. No cost is claimed (RULES §10.1): the run was local, with no billed or modeled launch, so the launch shape, rates and running interval are missing inputs.

<a id="from-a-plans-planning-cycle-to-the-statement-that-runs-it--2026-12-18"></a>
**From a plan's planning cycle to the statement that runs it · 2026-12-18.**
Under `dynamic` the planner loads every table it estimates, and the
statement that ran the plan used to load each one again: 2T load-table
requests for T tables. Now a planning walk keeps each answer — the
metadata pointer and the storage options the catalog configuration merged
into the walk's client; the catalog's copy of the metadata is not kept —
under the key an executor's
observation of the table is kept under: the catalog endpoint, warehouse
and token, the storage credentials, and the namespace and table
(`table_reader.rs`, `plan_statistics`; `scope.rs`, `remember_plan_load`).
Only a sharing planning cycle run with no statement running keeps them. When its
outermost cycle ends they are pending, and the next executor to start
either adopts them or drops them (`reader_scope.c`). It adopts them only
when all three of these hold (`fdw_stats.c`, `lakehouse_plan_is_fresh`):

- the cycle was the last one to plan;
- this executor is the first to start since, in the same client message
  (`GetCurrentStatementStartTimestamp`);
- its plan reads the same relations (`relationOids`). A plan cache copies
  the plan it builds, so the identity is not the plan's address.

These bound the answers' age to one client message; they are not plan
identity. A rule-expanded statement plans all its queries before it runs
the first, which may then take an answer the last one's planning received,
as fresh as its own. A subtransaction abort and the end of the transaction
drop the answers and forget the cycle (`reader_scope.c`): a plan made
before an error that a DO block or a procedure caught never hands its
answers to the cached plan that runs next.

*(2026-12-25)* A cycle may walk one table more than once: for two foreign
tables of one remote table, or for two snapshots of it. With table answers
kept (below), the later walk finds the first one's answer kept by the backend.
It stays the cycle's own answer while the pointer is the same, so a run that
must ask takes it, as it does after a single walk. Before, the later walk
turned it into a kept answer, which such a run refuses.

A statement that adopted them takes each answer once, when its first scan
of that table opens, and reads `metadata.json` at that pointer through its
own handle: every first read still reaches the provider (I1), except where
an earlier check counts ([§6](#checks-that-count-for-a-while--2026-12-24)). A foreign
scan of rows opens at executor start, and so does the parallel-aware
leader of a managed scan; a serial managed scan opens at its first fetch,
and so does a foreign table's whole-table count. A count the count path
serves plans no statistics walk, whatever its range table holds: since
2026-12-18 the foreign face's sizing declines every statement that path
serves, and it keys on the FROM clause (`fdw_plan.c`,
`fdw_trivial_count_of`), so a count through a pulled-up subquery or
through a view plans none, as the direct `SELECT count(*) FROM t` always
did. Nothing is handed to such a count, and it loads the table when it
opens. Any other count over a foreign table runs a scan, and is sized
like any scan: `count(*)` with a `FILTER`, with `OFFSET`, inside an
expression, under `DISTINCT` or under `GROUP BY ()`, and a count with a
qual. Until #438 the range-table test declined the first five of those
too, and left their scan to the estimate without a walk: `pg_class`'s,
else the 1,000-row default. They now plan a walk. A bare `EXPLAIN` of one
of them costs that request. An execution in the client message that
planned it does not, because planning's load replaces the executor's;
where the executor adopts nothing (for example a function's query
planned while a statement runs, `lakehouse.reuse_scope = off`, or a DML
statement planned at Bind and started at Execute), the statement loads
again. In the operator's metadata mode, whose estimate is not handed
over, an execution of one of them makes one request more than before
#438.
A table is not sized dynamically, and nothing is handed to its scans,
unless its user is no role or the current role exactly: the owner of the
innermost view naming it, or no role when that view is security-invoker.
A managed table's count through a pulled-up subquery is an ordinary scan:
`managed_count.c` rewrites the direct shape only, so the table is sized
and handed to its scan as any scan is.
So a cursor DECLAREd in one client message and first fetched in a later
one, and a portal bound in one and executed in a later one, read each
table they were handed at the pointer the DECLARE or the Bind planned; a
count's cursor loads at its FETCH and counts a commit made in between, as
the direct count always did. PostgreSQL takes such a statement's snapshot
at the DECLARE or the Bind. The answers end with the statement, at the
latest with its transaction.
A pointer whose metadata can no longer be read is loaded afresh, whatever
the error. *(Amended 2026-12-24: so is a table that cannot be planned at that
pointer, a manifest list or a manifest gone among the reasons. The table may
have been replaced since the planning, and stored metadata served without a
request ([§6](#checks-that-count-for-a-while--2026-12-24)) does not show it.)* A failure a fresh load cannot cure (refused storage
credentials, a corrupt file) thus costs one more load-table request and a
second read, and the second error is the one reported. Data files expired
between the planning and the first fetch fail the read as they would fail
any reader of that snapshot. A statement over T tables thus makes T
load-table requests, less one for each table whose answer the backend kept
(2026-12-22, "Table answers across statements").

Nothing is adopted by:

- an `EXPLAIN` without `ANALYZE`;
- a cached plan run again, which plans nothing: its executor loads afresh
  and sees a commit made since (2026-12-22: or uses an answer the backend
  kept, and then sees another engine's commit once that answer ends);
- a statement whose executor starts in a later client message than its
  planning: through the extended protocol a DML statement is planned at
  Bind and started at Execute, where PostgreSQL takes its snapshot;
- a plan made before an error a subtransaction caught;
- a cycle run while a statement executes, such as a function's query;
- a parallel worker, which imports the leader's plan;
- another catalog token, other storage credentials or another table,
  each of which is another key;
- a statement that does not share, or a cycle that did not
  (`lakehouse.reuse_scope = off`).

One case adopts them although PostgreSQL takes its snapshot later: a
procedural language's cursor over a data-modifying statement (`OPEN c FOR
INSERT … RETURNING`, or a data-modifying `WITH`) starts its executor at the
first FETCH, and, when only executor-free work runs between OPEN and FETCH
in the same client message, that executor is the first since the cycle. It
reads the table at the pointer OPEN planned; the answers stay within one
client message there too.

The statement reads the table at the pointer the catalog answered while
its plan was made: moments earlier in the same client message, or at a
cursor's DECLARE or a portal's Bind, much as PostgreSQL takes a statement's
snapshot when the statement starts. A commit by another engine in between
is seen by the next statement.
`fdw-dynamic-stats-check.py` holds a query over one table and a join over
two to one load-table request per table. It also holds a prepared generic
plan: its first `EXECUTE` makes one load, by planning, and its second
`EXECUTE` makes one load, by its executor, which sees a row committed
between the two. Through the extended protocol a SELECT makes one load and
an INSERT … SELECT two. A DO block whose caught error follows a planning
cycle makes its cached plan load afresh. A cursor over rows makes one load,
at DECLARE, and none at its FETCH in a later message. A cursor over a
count, direct or through a subquery, makes none at DECLARE and one at its
FETCH, counting the rows committed in between. Planning a count the count
path serves, direct, through a subquery or through a view the role owns,
makes no load-table request, in dynamic statistics and in the operator's
metadata mode. Under dynamic statistics, `count(label)`, a count with a
qual, and `count(*)` with a `FILTER`, with `OFFSET`, inside an expression,
under `DISTINCT` and under `GROUP BY ()` each make one.
`managed-parallel-check.py` pins a parallel managed portal, bound in one
message and executed in later ones, to the planning's loads only, which a
take at executor start satisfies. It also pins a serial one: bound in one
message and first executed in a later one, its scan opens at that Execute
and takes the planning's load there, one load in all, and reads the table
as Bind planned it, though the catalog answered a commit in between.

**Measured** (2026-12-18, [receipt](modules/fixtures/catalog-request-budget-2026-12-18.json),
`scripts/perf/catalog_request_budget.py`). The same 7 TPC-DS queries as
the 2026-12-17 receipt, the same cluster and method, tip `090723ddedb`
against this change, the change's arm first. Planning is unchanged, at 2
configuration and 44 load-table requests. The 21 executions, their own
planning included, made 264 load-table requests before and 132 after, with
no configuration request either way. A statement over T tables went from
2T load-table requests to T, and every result matched. Other sessions' work
loaded the machine during both arms, so no time is claimed. No cost is
claimed either (RULES §10.1).

### Concurrent table lookups · 2026-12-22

A planning cycle under `dynamic` used to ask the catalog for its tables one
after another: each statistics walk sent its load-table request and waited
for the answer before the next walk started. On the qualification rig a
load-table request takes about 28 ms at the catalog, so a statement over
five tables waited about 140 ms in planning for answers that do not depend
on each other.

**What changes.** Where the walks of one query level begin — the first
managed relation the planner builds for the level, or the first foreign
relation it sizes — the host names the level's tables whose statistics walk
will ask the catalog (`fdw_stats.c`, `lakehouse_stats_batch_level`): the
level's join-tree relations of this extension as the planner holds them after
pulling up subqueries and views and folding constants, read as the calling
user. It leaves out what the walks leave out: a sampled relation, an
inheritance parent with children, the target of an INSERT, a table the
planning cycle's statistics memo already holds and, when the level is named
from its first foreign relation, a relation the planner removed. A relation
the planner later proves empty is still named: deciding that up front would
run constraint exclusion, which caches into the planner's own structures.
A level of one relation is never batched. A subquery or CTE the planner plans on its own is
named when it is planned; a CTE nothing references is never planned, so
never named. It then admits each table as the walk admits it: a
capture-bound managed table, a relation the role may read no column of, a
bound or scoped table and a relation whose options the walk fails open on
are left to their walks. With two or more left, the core sends their
load-table requests together, at most `lakehouse.catalog_concurrency`
(`USERSET`, 1 to 32, default 8) at a time (`catalog_batch.rs`). The
configuration comes first, from the scope, the backend's memory or one
request, as the first walk would take it. Each answer, a refusal or a 404
included, stays in the planning cycle's scope under the table's observation
key; the table's walk takes it once and sends no load-table request. An
answer no walk takes ends with the cycle. The host asks the core first
whether a batch would be sent: in a planning cycle that does not share, or
one a running statement opened, it reads no table options and sends nothing.

**What does not change.** The requests are the walks' own: the same route,
prefix, bearer token, configuration and storage options, and one counted
request per completed exchange in the request ledger. Only the waiting
overlaps. A walk treats a batched refusal or 404 as its own request's
answer under the same configuration: a refusal is final; a 404 is final for
the lookup that asked for the configuration itself, as for the first walk
through a catalog, and followed as a moved route by the others, with one
more configuration and one more load-table request, as before; a walk that
finds the configuration renewed since (another walk followed a moved route)
loads afresh under the new one. No walk's outcome changes.

When every named table is found and walked, as in normal operation, the
statement sends exactly the walks' requests. When a lookup fails, or a named
table is not walked after all, a batch can cost more, never more than one load-table
request per table it named and one configuration request per catalog and
level. The cases known: a configuration that cannot be had (the batch's one
configuration request, then no batch); a route the catalog moved since the
backend kept its configuration (the batched load at the old route of each
further table); a missing table when the batch's order of first lookup
differs from the walks' (the planner walks managed tables first, in join
order; one configuration and one load-table request more or fewer); a
relation the planner proves empty (its batched load); and a relation named
from a level's first managed relation that the planner later removes (its
batched load).

The requests run on a current-thread runtime on the backend's own thread, so
the ledger's per-thread capture and the read profile see them, and the
host's interrupt probe drops the whole wave: every request has ended before
control returns to PostgreSQL, and no answer of an interrupted batch is
kept; the configuration request before the wave waits as a walk's does.
With `lakehouse.reuse_scope = off`, outside a planning cycle, for fewer than
two tables of a level or at a concurrency of 1 nothing is sent together.
DEBUG1 reports each batch that sent a request: `lakehouse: catalog batch: N
of M table lookups answered together in X ms (C at a time)`.

What remains serial: the metadata and manifests a walk reads when the
backend's statistics memo does not hold its table, and the executor's own
first observation of each table, except the check of its manifest list
(2026-12-25, below).
[Batch](../../src/backend/access/lakehouse/core/pgdatalake-core/src/catalog_batch.rs) ·
[Host](../../src/backend/access/lakehouse/fdw_stats.c)

### The manifest lists of one statement · 2026-12-25

With table answers kept and recent checks counting
([§6](#checks-that-count-for-a-while--2026-12-24)), what a repeated statement
still asks before its first data file is one small request per table, for the
table's manifest list. Each scan sent its own when it opened, one after
another.

**What changes.** A statement that adopts its planning's answers checks the
manifest lists of those tables together, at most
`lakehouse.catalog_concurrency` at a time, before its executor starts
(`reader_scope.c`; `reuse/validate/lists.rs`). A planning cycle notes with
each answer the list of the snapshot it planned, from its walk or from the
statistics memo. A scan of the statement that opens within two seconds of the
check of its list, through the same handle, uses the stored list the provider
confirmed and sends no request of its own. A scan that opens later asks.

**What does not change.** Every handle still asks about every list it reads:
the request is the scan's own, through the statement's handle, with its
credentials and the same comparison. Only its moment moves, from the scan's
opening to at most two seconds before it. A list that is gone, has changed or
cannot be checked is left to its scan, which asks again and fails, or loads
the table again, as before.

**Why two seconds.** The answer about the list is what tells a scan that
another engine expired the snapshot, so that it loads the table again. A
portal bound earlier, a cursor, or a scan that waits for another input of its
join may open long after the statement started, and must still find out:
`table-answers-other-engine-check.py` (`expired_after_planning_two`) expires
both tables between a portal's Bind and its Execute. What remains is an expiry
that falls between the early check and a scan that opens within those two
seconds. That read fails on a data file that is gone, as one does whose files
expire just after its scan opened.

**Which lists.** Those the backend stored earlier, with
`lakehouse.reuse_metadata` in an automatic mode and the block cache on. A list
that must be fetched is fetched by its scan. A kept answer that the statement
may not use names no list. Fewer than two lists, a concurrency of 1, a
statement that adopted nothing (a cached plan run again, a bare `EXPLAIN`, a
parallel worker) and a bound or scoped table send nothing early.

**What it can cost.** One small request for each list whose scan never opens,
such as a scan in a branch the executor does not reach, or opens later than
two seconds after the check, one for each list whose check failed, because
its scan repeats it, and one for a stored list the backend evicts between its
check and its scan. The statement waits for all the checks to end before its
first scan opens, the storage client's own retries included. While the store
keeps failing, the early checks therefore add their retries to those of the
scan, which asks again itself and, as before, may ask once more after loading
the table again. The host's interrupt probe ends the wave as it ends a catalog
batch. DEBUG1 reports it:
`lakehouse: checked N manifest lists together (C at a time)`.
No time is claimed for these checks alone. [A receipt of 2026-12-26](modules/fixtures/catalog-reuse-defaults-before-after.md)
times them together with the kept answers below and the checks that count for a while (§6).
[Wave](../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/validate/lists.rs) ·
[Host](../../src/backend/access/lakehouse/reader_scope.c)

### Table answers across statements · 2026-12-22

**Measured** (2026-12-26, [receipt](modules/fixtures/catalog-reuse-defaults-before-after.md)):
over 103 TPC-DS queries, each repeated within minutes in one session, the defaults
of `lakehouse.catalog_table_ttl_sec`, `lakehouse.metadata_validation_ttl_sec` and
`lakehouse.catalog_concurrency` together took 58.2 s against 107.0 s at SF1 and 393.3 s
against 447.9 s at SF10 (sums of medians of three), compared with 0, 0 and 1 on the same
build. The receipt does not separate the three, and says nothing about a first query.

With the configuration kept and the lookups of a level sent together, a
statement still asked the catalog for each of its tables: about 28 ms a
table on the qualification rig, on every statement, for an answer that
changes only when someone commits.

**What changes.** A backend keeps each table's load-table answer, the
metadata pointer and the storage options its configuration merged, for at
most `lakehouse.catalog_table_ttl_sec` (`USERSET`, seconds, 0 to 600, default 300;
`reuse/table_answers.rs`). Within that age a statement's lookup of the table
takes the kept answer and sends no request: neither the load-table request
nor the configuration request the lookup would make. The key is the
observation key of §4: the catalog, its token, the storage credentials, the
namespace and the table. The answer is kept when a walk, a statement or a
batched lookup gets it from the catalog. The metadata, manifest list and
manifests are read at the kept pointer as at an answered one, through the
same handles and the same validation (§6).

**When answers are kept at all.** Only in a statement that shares
(`lakehouse.reuse_scope = statement`; with `off` every statement asks, once for each table)
and only while the backend keeps the catalog's configuration
(`lakehouse.catalog_config_ttl_sec`
above zero). An answer carries the storage options merged from that
configuration, so it ends when that configuration may no longer be used or
the setting's age has passed, whichever comes first; any change of the
configuration age drops every kept answer. Ages count from just before
the request that returned the answer was sent.

**What ends a kept answer.**

- Age: an answer older than the setting (or than the configuration's age) is
  not used, and is dropped.
- A commit of this instance: each commit request or table creation this
  instance sends to a catalog, whatever its outcome, moves an
  instance-wide count (`catalog_epoch.c`). An answer kept under an older
  count is not used, in any backend. The count sits in the instance's
  shared memory when the library is preloaded and in a named DSM segment
  otherwise, attached when the library loads. So a backend reads a write
  of its own, of another backend or of the publisher in its next
  statement. Where the server has no shared memory to give at that moment,
  the statement that loads the library fails and the next one loads it
  again; a session that loads it by `session_preload_libraries` is refused,
  and can connect once there is.
- A commit of unknown outcome (no reply, a timeout, a 5xx, a redirect, a
  success that cannot be read, a 409 whose type does not say that nothing was
  applied, 04 §7 names those that do, or a table that cannot be read after a
  409): the catalog may still apply it after the count moved. Until the
  setting's ceiling (600 s) has passed since it was sent, no backend of the
  instance keeps or uses any answer. A commit the catalog applies later still
  than that can go unseen for up to the age.
- A fresh answer that names another pointer than one kept for the same
  table, under any storage credentials of the same catalog and token, drops
  those answers; when one of them could still have been used, it moves the
  count: another engine's commit seen by one lookup, or by a write session,
  ends every kept answer. An answer no lookup could use any more moves
  nothing.
- A failure: a refusal or a 404 for the table drops its answer and fails
  the walk, as without kept answers. A pointer the catalog has just given
  that cannot be read fails the walk and is not kept. A kept one is asked
  for again (next).
- A change of the setting, including `RESET`, a rollback and the end of a
  `SET LOCAL`, drops every answer the backend kept.

**A kept answer fails no read.** When a scan or a statistics walk cannot be
planned from a kept answer (its metadata or manifests are gone, or its
metadata lacks the snapshot the selector names), or when the kept schema
lacks a column of a name the scan reads, the answer is dropped and the table is loaded
and planned once more in the same statement. An answer to the statement's
own request is final; one its planning cycle received is not, when the table
cannot be planned from it. A table whose local definition names a column the catalog's schema
does not have therefore costs one load-table request in each statement that
reads that column. When an earlier scan of the statement already planned
from the kept answer, or from the one its planning cycle received, only a scan that names its snapshot by id is planned
again; any other, one of a tag or a time included, would read another
snapshot than the earlier scan did, so its error stands. What only the rows
show fails the statement as well: a column another engine replaced under
its old name with another type, or a data file expired after the scan was
planned, or deleted ahead of its snapshot's manifest list
([§6](#checks-that-count-for-a-while--2026-12-24)). An error does not repeat for the age, though: a statement that
fails or is cancelled while it is planned, started or run, its immediate AFTER
triggers and constraint checks included, drops every answer
the backend keeps, so the next one asks the catalog. A deferred constraint or
constraint trigger that fails as the transaction commits drops nothing: the
statement had already run. A utility command that
fails drops nothing of its own: it used no kept answer. A transaction that ends with `ROLLBACK`, or a
`ROLLBACK TO SAVEPOINT`, drops nothing: no statement failed.

**A kept answer serves a plain `SELECT` only.** A plain `SELECT` is one
statement the client sent that can run no other inside it:

- it is the statement of the client's message, or the one an `EXPLAIN` in
  that message explains, and it changes no data, in a CTE neither;
- each function and operator in it is built in and not `VOLATILE`, and none
  is one of the few built-in ones that run a query or the input function of a
  type they are given (`table_to_xml` and its kind, `pg_input_is_valid`,
  `pg_input_error_info`, `array_in`, `domain_in`, `record_in`, `range_in`,
  `multirange_in`), or parse the body of a function, whose literals run one
  (`fmgr_sql_validator`);
- each type in it is built in, and so is each column's of the foreign and
  managed tables it reads, for a scan may convert a column the query does not
  name: another's input or output function, or a domain's `CHECK`, may read a
  table;
- it locks no row (`FOR UPDATE`, `FOR SHARE` and their kind), in a sub query
  or view either: a row that another session updated meanwhile starts the sub
  plans' scans again in the middle of the statement, as the user of that
  moment;
- it names no table that the code of another extension reads: a foreign table
  of another wrapper, or a table of an access method other than the server's
  `heap` and this one;
- it reads no system catalog, nor a view of one such as `pg_stats`: only their
  columns may be arrays of any type (`anyarray`), a user's too, and `to_json`
  runs the cast function of the type it finds;
- it reads no more than 256 lake tables, each counted as often as the plan
  names it: a statement remembers what it observed of no more, and would ask
  again for one past them;
- it reads its lake tables in one way, through one server and as one user.
  An answer is kept for each way, so a table and a view of it whose owner has
  another user mapping could be read from two snapshots. A foreign and a
  managed table in one statement count as two ways.

It is judged as the server has rewritten it, so what a view or a row security
policy adds counts. The planner judges it once and marks the plan with the
user it was made for, and the executor reads the mark
(`PlannedStmt.extension_state`); run for another user, the plan asks. A `SET ROLE`
after a portal's bind changes no user of the scans the statement's own process
runs: each has it from the bind. The workers of a parallel scan start at the
first row, and read the same snapshot as the role of that moment.
PostgreSQL 17 and 18 have no such place in a plan, so the stock package keeps
no answer there ([module 06n](modules/06n-pg-compat.md)). Which
servers, users and tables a statement reads shows only in its plan, so
the planner may size such a statement from a kept answer; its run asks.

Everything else asks the catalog as it did before answers were kept, for
every table it reads, and so does whatever runs inside it:

- a statement that changes data (`INSERT`, `UPDATE`, `DELETE`, `MERGE`, or
  one of them in a CTE), and the action of a rule on it;
- a `SELECT` with a function of a user or an extension, with a volatile
  function (`random`, `setval`), or with a type that is not built in, a whole
  row of a table included, or that reads lake tables in two ways or more than
  256 of them, or a system catalog, or a table through the code of another
  extension;
- `SELECT count(*)` alone on a managed table: the planner puts a function in
  its place that counts by a statement of its own, the only one that reads the
  table. A foreign table's `count(*)`, or a managed one beside another
  expression, is judged as any `SELECT`;
- a statement a function, a trigger or a domain's `CHECK` runs, also while
  a literal is parsed, a parameter is bound or a transaction commits, also
  when its text is a copy of the client's (`current_query()`), and what an
  `EXPLAIN` it runs explains; and one in a process with no client, as an
  apply worker;
- every utility command: `COPY`, `CREATE TABLE AS`, `ANALYZE`, `DO`, `CALL`,
  a cursor's `DECLARE` and `FETCH`, SQL `EXECUTE`, and each one not named
  here, with what an event trigger it fires reads. The client's own `EXPLAIN`
  of a statement of the executor is the exception: that statement is judged as
  it would be alone. A statement prepared through the extended protocol is no
  utility command, and is judged as any other;
- every read of a transaction that has written a managed table, from the write
  to the transaction's end, in a portal bound before it too. The write notes
  the rows it replaces by their place in the files it read; an answer kept
  under another token, or handed to a portal by its plan before the write, may
  name files another engine has rewritten since, and those rows would show
  again;
- a scan opened outside any statement, as autovacuum's.

Two things follow. A kept answer decides no write: otherwise a `DELETE`
could miss a row another engine had committed and report success, and an
`INSERT … WHERE NOT EXISTS` could store that row twice. And one statement
never mixes a kept answer with a fresh one of the same table under one name:
nothing inside a served statement asks, but for the limits below, and nothing
inside one that asks is served. It
also holds in a parallel plan, whose workers start with no answers: a served
one has no function that could read in a worker, and its workers read by the
leader's plan. The answers a statement that asks receives are kept for the
reads that follow, and a write session asks the catalog as before (§4).

*(2026-12-23)* Earlier heads of this change served what ran inside a served
`SELECT` too, cursors, and `EXECUTE` of a prepared `SELECT`. A failure the
function caught, a commit, or the age could end the kept answer between two
reads of one statement, which then compared two snapshots. Narrower costs
those statements the requests they always made, and nothing more.

**Where the rule stops.** It is one statement's. A value one `SELECT` read, in
a transaction, and a later statement writes, is as old as that read was. The
judgement trusts the catalogs: a function that an index, a partition key, a
statistics object or a `CHECK` constraint the planner folds uses is `IMMUTABLE`
by its declaration, and is not looked at, though planning may run it. Nor is
what a built-in function finds by a type or a name and only a superuser can
make: an operator class that is the default of a built-in type that has none,
where whole arrays or rows are compared by it, or the modifier function of a
base type, which `to_regtypemod` and others that parse a type's name run. A
parameter's type is judged where the query uses the parameter: one the client
declares and the query does not name may be of a domain, whose `CHECK` runs a
function at the bind, before the statement does. That function asks, and where
it reads the same table as a user with another catalog token, whose answers are
kept apart, the statement may return the newer value it left in a setting
beside its own older read. A user mapping, or a server's or a table's options,
changed while a portal is open, between its bind and its last row, reaches each
scan that opens after the change: a foreign `count(*)` alone and a serial scan
of a managed table open at their first row, which may come late. With another
catalog token there, such a scan may read a newer snapshot than the statement's
earlier ones did. A portal that has read a managed table, or whose planning
asked the catalog for it, keeps that snapshot: where its transaction then
writes that table, and the portal then opens a scan of it, a row the write
replaced may show in that scan if another engine had rewritten its file before
the write. An answer is kept under the name the statement's tables have for the
remote one, so one remote table under two names is two tables to the rule, and
one statement may read them from two snapshots: two managed tables attached to
it through two servers, or two tables, foreign or managed, that spell its name
or its namespace in different case where the catalog takes either. The hold
after a commit of unknown outcome lives in shared memory: a server that
restarts meanwhile forgets it, and does not see that commit for up to the age
if the catalog applies it later.

**What is never kept.** An answer whose catalog sends storage credentials
with the configuration or the table. A lookup with no observation key also
keeps nothing (a token provider, a bound or scoped read). The core keeps
nothing until the host has registered the instance's count.

**The trade-off.** A commit by another engine (Trino, Spark, another
PostgreSQL instance) is unseen for up to the age: a statement within it
reads the table at the pointer kept before. `SET lakehouse.catalog_table_ttl_sec =
0` gives every statement a fresh answer, as before this change. The count
is one instance's: a streaming standby does not see its primary's commits
in it, and is another instance in this sense. The setting grants nothing:
everything read at a kept pointer is still read under the session's own
credentials and validated as in §6, and a catalog grant revoked meanwhile
is seen once the age has passed, at the latest. The ceiling is the
configuration's.

**Trace.** `lakehouse.request_stats()` counts the kept answers used,
`table_answers_used`: each one is a load-table request not sent.
*(2026-12-25)* `EXPLAIN ANALYZE` names each scan's own: `Iceberg table answer`
is `fetched` when the statement asked the catalog itself, `planned` when its
planning did, once or for several scans of the table, and `cached` when the
backend had kept the answer from before that, also where the plan handed that
one over. For the last two `Iceberg table answer age` gives the milliseconds
from just before that load-table request was sent to the scan's opening;
`TIMING OFF` leaves it out. Scans of one statement that share an observation
share its source. The line is the leader's. These print none: a plain
`EXPLAIN`, a bound scan, a managed table's certified cut, a managed table read
by PostgreSQL's own `Seq Scan` (as a serial read of every column with no
pushed condition is), a managed scan that never opened, and a `count(*)` answered without
a scan.

**Tests.** The core's tests (`reuse/table_answers.rs`) pin:
- a kept answer to no catalog request, and an age of zero to the old shape;
- age expiry, and a commit to no answer kept before it, including a commit
  sent while the request was out;
- a commit of unknown outcome to nothing kept or used while it may land;
- a fresh answer past a kept one, from another lookup or a write session,
  to the kept one's end;
- other credentials to another key, and a vending catalog to nothing kept;
- a statement that shares nothing, or a configuration not kept, to nothing
  kept;
- a kept pointer whose metadata or manifests are gone, or that lacks the
  snapshot or a column the scan names, to one more load-table request, and
  a fresh pointer with the same fault to none;
- the scans of one statement to one snapshot when a later one finds the kept
  answer outdated;
- a writing statement, its plan and the statements inside it, and a command
  that may store what it reads, to no kept answer;
- a configuration the backend keeps no longer to nothing kept;
- storage keys in the catalog's defaults, its overrides or the table's
  configuration to nothing kept, and a table creation or a commit sent
  during a batch to no answer kept before it;
- an answer's age to count from its request, and its end to the
  configuration's;
- an answer no lookup could use any more to move nothing;
- a new setting to an empty memory.
`table-answers-check.py` pins it against the live catalog: a kept answer
sends nothing, a Trino commit is unseen within the age and seen at zero,
an FDW insert from another backend or from the backend itself is read by
the next statement. `table-answers-other-engine-check.py` runs the two rules
above with Trino as the other engine: a new snapshot, a new column and
expired files are read at once, a replaced column fails one statement and
not its retry after a `ROLLBACK TO SAVEPOINT`, and two scans of a tag or a
time read one snapshot; a `DELETE`, an `UPDATE`, an anti-join `INSERT`, a
prepared statement, a CTE read or not, a trigger, `ANALYZE`,
`CREATE TABLE AS`, a `DO` block, a procedure, a deferred trigger, an event
trigger, a rule's action, a domain's `CHECK`, a cursor, and `EXECUTE` with
its parameters all see the other engine's row. A `SELECT` whose function
reads the table it reads sees one snapshot, whether the function first
catches an error, writes, or ends what is kept, and in a parallel plan. One
case lists what is served and what asks, by the parts of the `SELECT`: a
view, a window, a join, a bound statement and a parallel plan with built-in
functions are served, `EXPLAIN ANALYZE` too, and a `ROLLBACK` keeps what was
read. Four more pin what a plan's tables decide: a managed table with a domain
column the query does not name, a lone `count(*)` of one, a table of another
wrapper or access method, a system catalog, and more than 256 tables ask, and
a wrapper without a handler fails no query. The stock package runs the cases it has.
`table-answers-hold-check.py`, on a cluster of its
own since the hold lasts the ceiling, pins the hold: a commit a proxy
answers with 503 makes each of a backend's next statements ask the
catalog again. `fdw-dynamic-stats-check.py` pins a two-table plan
to no catalog request once its answers are kept. The fixtures that pin
per-statement request shapes, or read after another engine's commit in one
backend, set the age to zero. A fixture that ends a commit with its outcome
unknown holds its instance for the ceiling: `catalog-reply-loss-check.py`
runs on a cluster of its own, and `fdw-direct-write-check.py`, whose
lost-reply case holds too, runs after every fixture that needs a kept
answer.

The metadata objects read at a kept pointer are validated ([§6](#checks-that-count-for-a-while--2026-12-24))
when `lakehouse.metadata_validation_ttl_sec` does not cover them.
The executor batch is still the next step for a first statement.
[Table answers](../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/table_answers.rs) ·
[Epoch](../../src/backend/access/lakehouse/catalog_epoch.c)

### Scoped PostgreSQL reads · proposed 2026-12-13

Keep R1 for the handle cache. A fresh scoped handle cannot read another
handle's blocks. Under the proposed [scoped admission contract](#scoped-range-admission),
only the independent instance tier may satisfy a previously unseen data
range, after the provider authorizes this open of this object. R2 still
ends the handle and the authorization at statement exit. R3 applies to
each data object as well as the existing metadata checks. A table-level
check alone cannot authorize all its paths.

## 5. Slice 2 — manifest-length open (implemented)

GUC `lakehouse.skip_file_head`, bool, `PGC_USERSET`, `on` by default since
2026-12-06 (§9). It is read once per scan, when the scan's plan is prepared,
so every file that scan opens, its delete files included, is opened the same
way. With the setting off every request sequence is exactly what it was.

**What it does.** Every Parquet file open sent one HEAD to learn the
object's length, then two ranged GETs for the footer. The manifest already
declares that length (`file_size_in_bytes` on every data and delete file
entry) and the first footer range's response names it again
(`Content-Range`). With the setting on the opener takes the declared
length, places the footer from it, and sends no HEAD. The ranged read
behind it, `StorageIo::get_range_with_meta`, returns what the response
carries besides its bytes, the full object length and the ETag, with the
same request, accounting (`range_gets`, `range_bytes`, the header and body
timers) and body validation as `get_range`. The ETag is returned for slice
3's conditional GET; nothing reads it yet. A `file://` store answers the
same call from the file it opened: its length as stat'ed on that handle,
and an ETag the store builds from inode, mtime and length. A local stat is
not a provider request, and the setting applies there unchanged.

**One footer read for both open paths.** `read_parallel::read_footer` reads
the footer for the per-task open (`ParquetRows::open_internal`, through the
block cache, as the builder's own footer reads were) and for the lookahead
wave (`load_footer`, through the handle and never the cache, as before). It
takes an optional declared length. Without one it sends the HEAD, as before.
With one it reads the last 8 bytes at once, and a response the store gave
must name the declared length. A range the block cache served made no
request and is not checked again: that entry was fetched under the same
handle, which saw the response. The wave keeps its footer-slot admission,
its timeout and its cancellation; only its HEAD is gone.

**The loud-mismatch rule.** A length in a response that differs from the
manifest's is `StorageError::Decode`: "object size N differs from the
manifest's M". The open raises it before that file yields a row, and no
HEAD follows. What the file has cost by then depends on how it was opened.
A footer read costs up to two ranges. A file a look-ahead wave had read is
read twice: the wave keeps no failed footer and caches nothing, so the open
the file then gets reads its footer again before raising. The per-task open
alone has cost the file at most two requests; with the wave before it, at
most four. Earlier files of the same scan may have returned rows by
then. A shorter and a longer declared length both fail this
way (the store clips a longer one, and the `Content-Range` still names the
true length). A declared length too short to hold a footer, or a negative
manifest size, is refused without a request. A declared length whose footer
would begin past the object's end is refused by the store itself (416 on
S3), before the reader has a length to compare. The deletion-vector reader
applies the same law: its trailer's range response supplies the length the
HEAD used to.

**Which opens skip the HEAD.** Every row but two is pinned by a signed wire
test in the Rust core (`read_task_tests.rs`, `puffin/selected.rs`,
`scan.rs`). The format 2 deletion-vector path and the
last row, the COW rewrite and the write path's deletion-vector read, are
read from the code: no test counts their requests. The smoke, through
PostgreSQL on both faces, establishes the data file's per-task open and the
scans opened outside the executor. Its tables carry no deletion vector and
no Parquet delete file, and it opens one file at a time
(`lakehouse.file_open_concurrency` is 1), so the wave row and the
deletion-vector and Parquet delete rows are Rust-only.

| Open | Setting off | Setting on |
|---|---|---|
| Data file, per-task open (both faces) | HEAD, then 2 footer ranges | 2 footer ranges |
| Data file, lookahead wave (bound reads) | HEAD, then 2 footer ranges per file | 2 footer ranges per file |
| Deletion-vector (Puffin) file, format 2 | one whole-object GET | unchanged: no HEAD to skip |
| Deletion-vector (Puffin) file, format 3 | HEAD, trailer, magic, footer, blob ranges | the same without the HEAD; the trailer's response must name the manifest's size |
| Parquet position-delete file | one whole-object GET | unchanged: no HEAD to skip |
| Parquet equality-delete file | one whole-object GET | unchanged: no HEAD to skip |
| COW rewrite (`pg_datalake_rows_open_path_interruptible`), the write path's deletion-vector read | HEAD | unchanged: no manifest entry to trust |

**What is unchanged.** With the setting off, every request sequence is
exactly what it was, pinned by the same tests. The setting is a per-scan
snapshot taken when the scan's plan is prepared: a parallel worker opens
its files with the leader's value, which the exported plan carries (§4),
and a scan opened outside the executor reads it too. Rows, plans and
digests do not depend on it (I2). A first read of any data file still reaches
the provider (I1, R1 with the exceptions it names): the footer's tail range stands where the HEAD
stood. Bound and scoped reads open their objects as the seam in §4 says.
The format 2 deletion-vector path and the Parquet delete files, read
whole, make the same requests under both settings.

**Measured.** Same drill, same origin, the two reuse settings the only
difference: arm off has both off; arm on has `lakehouse.reuse_scope =
statement` and `lakehouse.skip_file_head = on`. The arms were measured in
pairs in one backend, which arm goes first alternating, 7 pairs, 10 ms
emulated per request, FDW face (the managed face's medians are within 4 ms
of these). Requests are identical on both faces and across pairs, and so
are the results. Latency is client wall time in milliseconds. Evidence:
emulator or fixture for request behavior; local runtime for SQL results.
The machine carried an unrelated build's load during the run, which the
pairing shares between the arms; the request counts are the oracle here.
[Paired receipt](modules/fixtures/reader-reuse-length-paired.json)

| Workload | Requests off | Requests on | Median off, ms (min–max) | Median on, ms (min–max) |
|---|---:|---:|---|---|
| W1 short read, one scan | 9 | 8 | 112.1 (105.3–115.5) | 98.9 (96.3–101.5) |
| W2 three scans of one table | 27 | 8 | 328.9 (318.9–332.5) | 96.9 (91.8–102.5) |
| W3 twelve-file scan, one scan | 54 | 42 | 655.6 (643.7–658.6) | 508.5 (504.2–531.8) |
| W8 function and two subqueries | 27 | 16 | 328.4 (321.3–331.6) | 195.0 (188.8–200.4) |
| W9 two warehouses, two scans | 18 | 16 | 217.7 (215.3–219.0) | 193.8 (191.6–195.0) |

What this establishes:

1. **No file open sends a HEAD.** The on arm records `data_head` 0 on every
   workload and the product ledger agrees (`head_gets` 0). Against slice 1
   alone (statement scope on, this setting off) each workload lost exactly
   one request per file open: W1 9 → 8, W2 11 → 8, W3 54 → 42, W8 19 → 16,
   W9 18 → 16. A scan opened outside the executor honors the setting too:
   in the cursor probe, ANALYZE of either face, before a cursor is opened
   and while one is open, sent no HEAD and the same footer and data ranges
   as with HEADs (one open, then two: two and four footer ranges). The
   drill asserts both counts.
2. **Latency follows requests.** On the FDW face each arm's median divided
   by its request count is 12.1–12.5 ms on all five workloads: a removed
   request removes its round trip, about 12 ms here as in §4. W2 keeps 29%
   of the off arm's median, W8 59% and W3 78%. W1 and W9 differ by one and
   two requests, 13 ms and 24 ms less: the expected direction. This run's
   ranges lie within 12 ms of the median, except the on arm of W3, which
   reaches 23 ms above it.
3. **The managed face issues the same requests**, and its medians track the
   FDW face's within 4 ms on every workload and arm (108.8 → 97.9,
   328.7 → 100.0, 653.7 → 509.5, 332.2 → 194.5, 219.2 → 196.3).
4. **Rows do not depend on the setting** (I2). Every workload returned its
   expected value under both arms. With both settings on, a foreign-table
   cursor returned the rows of the snapshot it was declared on and a
   managed cursor those of its first fetch; a statement after another
   engine's commit made a full walk (12 requests instead of 14, the two
   HEADs gone) and returned the committed rows; seventy open cursors kept
   seventy scopes, and the failed planner estimates left none, as on the
   base.
5. **Nothing else moved.** This slice's two arms differ in more than the
   HEADs, since the on arm also turns the statement scope on: W2 goes from
   3 catalog walks to 1, from 6 footer ranges to 2 and from 3 data ranges
   to 1, and W8 from 3 to 2, 6 to 4 and 3 to 2. Against slice 1 alone (the
   statement scope on, this setting off) the on arm of this receipt differs
   from the on arm of slice 1's in `data_head` alone, on every workload and
   both faces (W1 1 → 0, W2 3 → 0, W3 12 → 0, W8 3 → 0, W9 2 → 0): every
   other request kind is identical, and exactly one HEAD per file open is
   gone.

## 6. Slice 3 — cross-statement reuse: `validate` (implemented), `root` (planned)

<a id="metadata-proof"></a>
### Automatic metadata proof · 2026-12-15

A dynamic planner can populate the backend metadata store. Execution
may start much later, including after a role change or object replacement.
Reuse the bytes under the existing authority and object key. Never import
a planner handle, grant or statistics memo as proof for reading rows.
A fresh executor handle still visits the catalog and checks each retained
object under its own credentials. *(Amended 2026-12-18: the first
statement to run a plan, in the client message that planned it, takes the
load-table answer its planning cycle received under the identical catalog
token, storage credentials and table instead of visiting the catalog again
([§4](#from-a-plans-planning-cycle-to-the-statement-that-runs-it--2026-12-18));
its handle still reads the metadata and checks each retained object under
its own credentials. A serial managed scan of a cursor or a portal opens
at its first fetch and takes that answer then, however much later in its
transaction. A count the count path serves is handed nothing and loads
the table at its first fetch; any other count over a foreign table is a
scan like any other, and takes that answer at executor start. A plan run
again visits the catalog as before.)* *(Amended 2026-12-22: within
`lakehouse.catalog_table_ttl_sec` either may use the load-table answer the backend
kept instead, §4, "Table answers across statements".)* *(Amended 2026-12-24:
within `lakehouse.metadata_validation_ttl_sec` a check that this backend made under
the same credentials, planning's included, stands for a new one of a manifest
and of a uniquely named `metadata.json`; the manifest list is asked about by
every handle, [below](#checks-that-count-for-a-while--2026-12-24).)* Within a handle the normal block cache
can satisfy subsequent reads.

On paths where small responses stall, compare `reuse_metadata = auto_prefix`
with the default `auto`. This is a transport choice. Each retained eligible
object that is asked about still costs one GET on a match. Use the same length rule as
[21a](modules/21a-instance-ranges.md#choosing-the-validation-range).
Request bytes 0 through 2047 for lengths above 2048, otherwise byte zero.
Empty objects require a whole read. Budget 2047 additional response bytes
per widened probe. Count actual received ranges in origin statistics.
Keep the Parquet setting independent so each cost can be measured alone.

In `auto_prefix` require one complete signed 206 with If-Match and compare
the entire returned prefix, total size and strong S3 ETag. A changed object
can shrink below the requested prefix. On a failed precondition or content
mismatch discard the entry and require a new complete whole response.
An object disqualified by `validate` stays uncached and also requires a
complete whole response in `auto_prefix`. Never splice a retried tail
into a proof. Denied and missing objects evict
and fail. Propagate interruption and transport errors. No stale fallback.
Keep the default one-byte `auto`, explicit 304 `validate`, `off`, cache
disablement, admission and eviction policies unchanged.

### Checks that count for a while · 2026-12-24

Within `lakehouse.metadata_validation_ttl_sec` (300 seconds by default) of the last
request that showed a stored manifest or `metadata.json` current, a read
serves the stored bytes and sends no request, in every mode of
`lakehouse.reuse_metadata` that stores metadata (`off` stores none).

**A `metadata.json` counts only when its name holds a UUID.** Such a name is
never used twice. `v3.metadata.json` may be: a table dropped and created again
can answer it with other content (§1), so every handle asks about it as
before. The common catalogs and engines write a UUID into the name.

**The manifest list is always asked about.** Each handle that reads a table
sends one small request for the snapshot's manifest list, whatever its age;
a statement over several tables may send them together (§4, "The manifest
lists of one statement").
An engine that expires a snapshot deletes that list, so a statement that
starts from a kept table answer, or from the one its planning received,
still finds out, and loads the table again (§4, "A kept answer fails no
read"). The same request carries the reader's
credentials, so a revoked storage grant is refused in the next statement,
one that the manifests alone could answer included. A table without a
snapshot has no list: within the age a statement reads it as empty and asks
the object store nothing, a revoked grant notwithstanding. Data files are checked by
each handle as before, unless a superuser sets the age of
[the next section](#checks-of-data-files-that-count-for-a-while--2026-12-27).

A check of the other objects counts only while all of these hold.

- **It is young enough.** The age runs from the moment before the request was
  sent, a fetch or a validation. A read it saved does not renew it. The age
  used is at most ten minutes, the ceiling of `lakehouse.catalog_table_ttl_sec`.
- **The instance's write epoch has not moved since** (§4, "What ends a kept
  answer"). Each commit request or table creation this instance sends moves
  it. So does a fresh catalog answer that shows another engine's commit to a
  table whose kept answer could still have been used. Either ends every
  check, of every table, in every backend. A commit of unknown outcome holds
  checks off as it holds table answers off.
- **The statement may use a kept answer** (§4, "A kept answer serves a plain
  `SELECT` only"). Writes ask for every object, and so does every read of a
  transaction that has written a managed table. An `INSERT` into a foreign
  table changes nothing its own transaction reads before the commit, so the
  reads after it may use a check.
- **It was made for the same storage credentials, endpoint and key.**
- **Nothing has gone wrong since, and the setting is the same.** Each of
  these ends every check: a statement that fails while it is planned, started
  or run (a deferred constraint fails later, at the commit, and ends none:
  §4); a lookup's load-table request that fails, one of several sent
  together included, although the statement then follows a moved route and
  succeeds; a kept table answer, or the one planning received, that did not
  serve; a
  change of
  `lakehouse.metadata_validation_ttl_sec` or of
  `lakehouse.catalog_config_ttl_sec`. A change of `lakehouse.catalog_table_ttl_sec` drops
  the kept answers (§4) and no check.

The catalog's answer still decides which metadata is read, so a new pointer
is followed at once. The setting costs this: a storage policy that comes to
refuse `metadata.json` or a manifest but not the list is seen for them once
the age has passed, and so is either object deleted alone. An engine that
deletes a snapshot's files before its list leaves a short time in which the
list still answers. A statement that starts then from a kept answer, or from
the one its planning received, can fail at a deleted data file (§4), at any
`lakehouse.catalog_table_ttl_sec`; the next one asks.

Zero asks for each object, as before. PostgreSQL 17 and 18 have no shared
write epoch (§4) and always ask. `validations_skipped` in
`lakehouse.request_stats()` counts the requests not sent.
[Rule](../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/metadata_age.rs)

### Checks of data files that count for a while · 2026-12-27

Before a handle serves cached ranges of a data file it asks the provider for
one byte of it ([21a](modules/21a-instance-ranges.md)). Every process that
opens the file does, parallel workers included, one file after another.
`lakehouse.parquet_validation_ttl_sec` lets one such check stand for later ones
in every process of the server. It is **off by default (0), at most 600
seconds, and only a superuser sets it**: it is the deployment policy that
"Admission" below asks for, by which an operator accepts the lag described
here.

**The record.** The instance cache's owner keeps, in memory, when each file
was last shown unchanged and readable, for at most 16,384 files outside
`lakehouse.memory_budget`. A new file at capacity displaces the least
recently recorded check. A newer check replaces the old one in recording
order. Looking one up leaves both its position and expiry alone. The
index holds one position per file and shares the key between the lookup
and order indexes. Its memory cost is additional to the check itself.
The owner is told by the process that asked, of a check or of a
cold handle's first read, with the time just before the request was sent.
The owner decides nothing. A reader gets the time with the cached copy's
length and validator, in the exchange it makes anyway, and decides itself.
With the setting at zero no message differs from before.

**A check counts only while all of these hold.**

- It is of the same database, role mapping, credentials, endpoint, table,
  snapshot, schema, object, length and strong validator.
- It is younger than the age. A read it saved does not renew it. The clock
  is the machine's own since its start, suspended time included.
- The instance's write epoch is the one the scan was prepared under (§4,
  "What ends a kept answer"): any commit of this instance, to any table,
  ends every check for the scans prepared after it. While a commit's outcome
  is unknown each process counts for itself, so nothing is compared and
  every scan asks.
- The statement may use a kept answer (§4, "A kept answer serves a plain
  `SELECT` only"). Any other asks, and its checks are not recorded.
- No query of this backend has failed since, in planning or as it ran, and
  no lookup or kept answer of it: its next scans ask about everything checked
  before. A utility command that fails, `ANALYZE` for one, is not a query in
  this sense; the last rule covers a data file it could not read.
- The validation-age study is off in this backend; it needs every request.
- The owner has not been told since of a data file refused, missing, changed
  or unreachable. When it is, it forgets every check and takes none that was
  sent before. A scan with the setting above zero that reads the file through
  the instance cache tells it, in any statement: a write or an `ANALYZE`,
  which take and leave no check, too.

This last rule ends checks early where it can. It is no guarantee; **the age is
the only bound to rely on**. Nothing is told of a manifest or a delete file,
or by a scan that does not read through the instance cache, for example: with
`lakehouse.instance_cache`, `reuse_scope` or `skip_file_head` off,
or `cache_max_bytes_kb`, `range_cache_disk_kb`, `range_cache_memory_kb` or
`instance_cache_memory_kb` at zero; without a running owner; of a managed table
read through a bound root; or of a table whose storage endpoint and
credentials are not set on the server and its user mapping. Nor by a backend at zero or in the
validation-age study, by a cancelled read, or when the owner cannot take the
message at once.

A change of the setting ends no check, and neither does one of the settings
of the metadata: a session that applies its own as it starts would otherwise
gain nothing from the others. To ask, set zero.

**Workers and helpers** never judge the statement themselves. The backend
that prepares the scan decides once, on its own thread, and exports the age,
the epoch and the time of its last failure with the plan. A worker uses them
only with its own admission, credentials and handle. The age is measured when
a file is opened, so a client that fetches a result in steps and opens one late
asks if the check is old by then (a `DECLARE`d cursor always asks). As before,
a handle that has opened a file does not ask again.

**What it can miss, for at most the age.** A storage policy that comes to
refuse data files but not the manifest list, and a data file deleted alone:
ranges in the cache still answer. The first range that is not there fails the
statement and, when the owner is told, ends every check. Because the manifest
list is asked about by every handle, a revoked grant that covers it is refused in the next
statement. Rows are never wrong: a data file never changes under its name,
and a range the cache lacks is requested on condition of the validator the
cached ones have.

It needs the instance cache. Without one, with `lakehouse.reuse_scope = off`,
for managed tables read through a bound root and on PostgreSQL 17 and 18,
which have no shared write epoch, every file is asked about. A backend that
loads the library during its first statement asks in that one. In the fork
`data_checks_skipped` in `lakehouse.request_stats()` counts the files not
asked about.

**Measured** (2026-12-27, [receipt](modules/fixtures/data-validation-age-before-after.md)):
over 26 SF10 queries on the merged build, one session repeating each query, the
sum of the medians of three was 106.07 s at 0, the default, and 79.20 s at 300
seconds; about 2,500 checks a round became at most 2. The record was warm for
nearly every timed read, which is the best case.
[Rule](../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/data_age.rs) ·
[Fixture](../../src/test/lakehouse/fixtures/data-age-check.py)

### Bounded manifest validation

2026-12-15 amendment. See the [SF100 configuration guide](../../scripts/perf/sf100.md)
for effective settings, deployment scope and a paired sweep.

After the ordinary scan has checked and decoded its manifest list,
`lakehouse.manifest_validation_concurrency` (1 through 8, default 1)
permits a window of conditional checks. Only interruptible opens
using `reuse_metadata = auto_prefix`, the statement's unbound S3 handle
and the enabled cache qualify. A planner memo never grants access.
Bound reads, replacement, per-open handles, ordinary cold reads,
`auto` and explicit `validate` keep their existing paths.

    fresh manifest list -> root, spec and handle checks
                        -> up to W retained manifest probes
                        -> release in list order -> decode -> plan
                           mismatch -> discard -> checked whole read

Stop a window at an unknown spec, invalid path, different handle,
duplicate key, handle hit, missing eligible validator, or a manifest whose
earlier check still counts ([above](#checks-that-count-for-a-while--2026-12-24)),
which needs no request. Use the same
partition spec index for admission and decoding. If the table omits
all specs, [spec 06](06-execution.md) admits only implicit ID zero.
Check every child against the table root before issuing its GET. Only overlap
the bounded checks. Keep the retained bodies by reference. At most W
prefix responses of up to 2 KiB each plus request state and keys can
be in flight per open. Whole refetches and Avro decoding remain serial.
Do not hold a cache lock while waiting. Count each attempted proof,
including speculative work. Count each matching response at validation,
even if an earlier error prevents consuming its bytes. A failed scan
can issue up to W-1 later checks within the same window.
No later window may start on failure.

Charge the handle lookup once when the walk demands the manifest,
including a denied request or an interrupted wait. Looking ahead
does not count as a block-cache hit or miss. A completed denial always
takes precedence over a handle hit.

Share the ordered future scheduler with recorded inventory validation.
A completed denial or removal invalidates that object's retained entry.
Report failures in manifest order. A later reply cannot publish bytes
to the handle before its turn. Poll cancellation on the caller's
thread and drop outstanding work on interruption. Keep the callback
local to this open, outside the statement memo. Keep width independent
of the Parquet range and file-open budgets. Range header and body
timers sum request durations that can overlap. Use elapsed SQL time
for latency. The [fixture](modules/fixtures/manifest-window.md) checks
ordering, cancellation and recovery.

### Policy settings

GUC `lakehouse.reuse_metadata`, enum `auto` (default), `auto_prefix`,
`off` or `validate`.
`lakehouse.reuse_max_bytes`, integer bytes, default 67108864 (64 MB). Both
`PGC_USERSET`; the first is read at each read of a metadata object, the
second when it is set. `root` is not offered: it would serve the objects a
validated `metadata.json` names without a request of their own, which
amends invariant I1 and needs the owner's sign-off as such. With the setting
off, every request sequence is exactly what it was.

The smoke's `default` arm sets none of the three reuse settings, and checks
all three at their default from the default source before anything runs.
The check matters for this one: the arm's shape cannot tell a probe from a
whole fetch, so a role's, a database's or the configuration file's
`lakehouse.reuse_metadata` would pass it unnoticed. The workloads of every
arm but `validate` also assert that no probe is sent. The 56-file drill of
§9 does the same: all three at their default from the default source before
anything runs and before each of its `default` samples, and no probe from
either of its arms.

**Explicit validate mode.** A handle's first read of a metadata object it reads
through an unbound S3 location (`metadata.json`, a manifest list, a
manifest) is, when an earlier statement through the same principal stored
that object and no check of it still counts
([above](#checks-that-count-for-a-while--2026-12-24)), a one-byte conditional
GET: `GET` with `Range: bytes=0-0` and
`If-None-Match: <etag>`, signed with the handle's credentials. A 304 serves
the stored bytes. A 206 retires the checked entry before the whole fetch.
The new object can be read even if retention fails. A 401 or 403 fails
closed and drops the entry. A 404 drops it and raises not-found. A full
body (200) answering the ranged probe disqualifies this object from
conditional reuse. The plain fetch follows without filling the store.
No other answer serves stored bytes.

The mode cuts bytes and parse time, not request count. Each stored object
still costs one request per handle that reads it (but see
[§6](#checks-that-count-for-a-while--2026-12-24)), a one-byte probe where it
was a whole GET; the catalog walk is unchanged, and the catalog pointer is
re-read by every statement (R3), so another engine's commit is a plain walk
of the objects it names. *(Amended 2026-12-22: unless the backend keeps the
table's answer within `lakehouse.catalog_table_ttl_sec`; with that setting at zero
it is re-read by every statement.)*

**The store** (`reuse/store.rs`). A bounded per-backend map of an object's
bytes and the ETag they were served with, keyed by the storage authority a
handle was opened for (endpoint, region, access key and secret, as one
SHA-256 digest), its bucket and its key: the statement scope's handle key,
with the bucket beside it. Only the digest is kept; no credential is. Only
an unbound S3 handle carries an authority (`StorageIo::open`); a bound
read's handles, and local and `http` stores, carry none, so nothing of a
bound read reaches the store and nothing of the store reaches a bound read.
A parallel worker is a process of its own. `lakehouse.reuse_max_bytes` caps
the payload bytes held; past it the entry used longest ago is dropped, and
an object larger than the cap is never kept. The setting reaches the store
when it is set, reset or rolled back: the cap is applied at once, and what
no longer fits is dropped the same way; a cap of 0 holds nothing. The cap
counts payload bytes only. Per entry a 32-byte digest, the key and bucket
strings and the map slot are outside it, as is the set of up to 1024
unqualified objects. An ordered recency index selects each victim
without scanning the map. The block cache in spec 15 §6.2 uses the
same data structure with independent keys and lifetime.

**Changing generations and funding retention.** A mismatched automatic
probe or an explicit 206 retires only the allocation checked. A late
probe cannot remove a different allocation through this comparison.
The probe releases its own pin before the replacement read. An
existing reader pin remains valid and funded. Validation ages, proof
requirements and permissions stay the same.

Before a cold or pinned GET, the validator registers at most one
[pending fill](../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/store/fill.rs)
per authority and object in a hash set. The entry key itself doubles
as the identity of that attempt. A discard, disqualification or zero cap
can cancel it. A later load has a different identity. A late fill can
neither publish through the new claim nor erase it. A denial or
not-found on any plain GET cancels that authority's pending fill. A
cold GET adds no probe event. A whole read following a 206 with a weak
or missing validator leaves just the original discard in the ledger,
even on refusal. Errors and cancellation clear the publisher's claim.

Other readers do their own authorized GET without waiting for the first
reader or sharing its proof. If the publisher fails, a successful peer
may have to read again next time. The additional transient index costs a
key and a slot per active publisher outside the payload cap. The key is
reused on successful insertion. The set can keep its bucket
capacity at the high-water mark. It drops the claim on completion.

Both the validator and the block cache borrow the caller's bytes for
admission. Decline empty, oversized or duplicate fills before requesting
credit. Also decline unqualified validator keys and subtract live Parquet
descriptor charges from the block allowance. Outside either cache lock,
request retention credit when tracking applies, then copy into a private
buffer. Recheck eligibility when publishing. The claim may have been
canceled, another block fill may have won or the limit may have shrunk.
A race can still cost a copy. Release its credit with the last holder. A
refused fill cannot evict unrelated keys. The validator and handle continue to pay separately.

The [W14 fixture](../../src/test/lakehouse/fixtures/reader-reuse-smoke.py)
warms a three-object working set, then grows the metadata JSON to one
byte above the entire budget. The first read checks and refetches. The
next read fetches directly with no probe of the old generation. Both
neighbors still validate. After restoring the original document and
capacity, require a cold fill before the next warm probe.

Only a completed, authorized plain fetch fills the store, and only from a
strong `ETag` (not `W/`): a weak validator compares representations that are
merely equivalent, and no validator leaves nothing to ask by. An object
served without one is fetched, and that read does not keep it; a later
plain fetch that comes with a strong `ETag` stores it, and the reads after
that probe again.

**How a validated entry meets the block cache** (`reuse/validate.rs`). The
validator sits where the metadata reads were: `metadata.json` in the
statement's observation (`TableReader::observe`), through
`reuse::validate::read_pointer_target`, and in `plan_snapshot` the manifest
list, through `reuse::validate::read_list`, and each manifest, through
`reuse::validate::read`. With the
setting off, or through a handle without an authority, each is the read it
was: a manifest list and a manifest the cached read of spec 15 §6.2;
`metadata.json` the uncached read of spec 15 §2a's correction, a GET on
every read, because its path may be served with new content. With the
setting on, the handle's block cache is asked first: a hit is no request,
the entry having been fetched by this handle or kept after its validation
in this statement. On a miss the validator runs, and what it returns is
kept under the handle as a fetched entry is, so the handle's next read of
the object is again no request (I1: the probe was that handle's first read,
and it reached the provider). Under the statement scope the statement's one
handle reads each object once, as before; with the scope off, each object's
handle of its own asks for itself, once per scan.

`metadata.json` under `validate` is served from the handle's block cache
to a later read of the same statement, as the other two kinds are. That is
one snapshot per statement (§4, "What changes for rows"): every scan of a
statement observes the table as its first scan did, and the statement's
first read of the pointer's target reached the provider, by its fetch or by
its probe, or an earlier probe still counted ([§6](#checks-that-count-for-a-while--2026-12-24)). A client that binds no statement (a token provider's) leaves no
observation in the scope and walks again inside the statement, through the
statement's handle: its second walk reads the pointer's target from that
handle, and sees the first walk's snapshot. The next statement's first read
asks again, or an earlier check counts. With the setting off the same second walk fetches, and sees
what the provider serves now.

**Explicit validation can use the store at zero block capacity.**
With `lakehouse.cache_max_bytes_kb = 0` the automatic modes bypass the
store. In `validate` mode the handle keeps no blocks, so each stored read is
its own probe, where no earlier one counts. Under the statement scope the scans after the first of one
table plan from the shared observation and read its manifest list and
manifest again: three scans of a one-manifest table make seven probes where
the cache on makes three (one per object, and two more per later scan),
each answered 304 and each still reaching the provider. The rows and the
catalog walk are the statement's either way. The block cache's own reads
answer to spec 15 §6.2: with the cache off each scan reads its file's
footer and data itself.

**Every answer to the probe.**

| The probe's answer | The read | The entry | Counted as |
|---|---|---|---|
| 304 | the stored bytes | kept | `validated_reuses` |
| 206, strong `ETag` | the object fetched again, behind `If-Match` of the `ETag` the 206 named | checked entry retired before refetch, replacement retained only if admitted | `invalidated_discards` |
| 206, weak or no `ETag` | the object fetched again | dropped; this read does not fill, and a later plain fetch under a strong `ETag` stores the object again | `invalidated_discards` |
| 401, 403 | denied: an error, no bytes | dropped | `auth_failures` |
| 404 | not found: an error | dropped | `invalidated_discards` |
| 412 on the refetch, or a body that is not the length the 206 named | an error: replaced after its validation, or not what its validator said; two generations of one object are never read | dropped | `invalidated_discards` |
| anything else, then a plain fetch that succeeds | the plain fetch | dropped; the object is remembered as unqualified, in a bounded set of 1024, and is never probed or filled again | `invalidated_discards` |
| anything else, then a plain fetch that fails | that error | kept: nothing was learned | nothing |
| the client's retries exhausted (5xx, 408, 429) | by the plain fetch's outcome, as one of the two rows above | | |

`validate_gets` counts each probe when it is sent, whatever comes back: a
probe the client retries internally is one probe in the ledger and more on
the wire, and a probe to a provider that cannot be reached counts with no
exchange at all (the catalog ledger of §2 counts no request that got no
response). Each probe then ends in exactly one of the other three counters,
unless it had no outcome: the read was interrupted, or the provider failed
the probe and the plain fetch alike
(`a_probe_to_an_unreachable_provider_counts_with_no_exchange` and
`a_failed_provider_raises_and_the_entry_stays` show probes with none).
In `lakehouse.origin_stats()` a probe answered 304 counts as a ranged read
of no bytes, and one answered 206 with the one byte it asked for as a
ranged read of one byte; no other probe counts there (a 206 with another
body is an error before it is counted).

**What a 304 proves.** What the server that answers it says: `If-None-Match`
is compared by weak comparison and the client follows redirects, so the
decider is whoever answers the probe. That is why a deployment is qualified
before its 304s are trusted, by the protocol of spec 21 §6.1 (the provider
build, encryption mode and credential path pinned under test, and a full
body to a ranged conditional GET disqualifying), which no fixture receipt
stands in for.

**Why the refetch is pinned.** The 206 names the object's new `ETag` and
its length. The read behind it carries `If-Match` of that `ETag` and must
return a body of that length under that same `ETag` (spec 21 §6.2: later
misses of a pinned object carry its version, and a replacement of a pinned
object is an error, never a silent refresh). A body under another tag is
not the generation the probe named, its length notwithstanding: the read
raises `object … is not the bytes its validation named` and the entry drops.
A metadata object is read whole, so the refetch is the only read that
follows a validation in the same statement.

**What the client can and cannot tell.** `object_store` reports 304, 401,
403, 404 and 412 as errors of their own kinds. Every other answer is one
generic error: a full body to a ranged request, a `Content-Range` for
another range, 416, a redirect, a 400, a 5xx or a 408 once the client's
retries run out, and a transport failure.
The validator does not tell among them by their message: it makes the plain
fetch that a read is always allowed, and the fetch's outcome decides (the
two "anything else" rows). A provider that fails the probe and the plain
read alike costs the statement one more round of the client's retries before
the error it would have raised, and teaches the store nothing.

**Not changed.** The managed cut's authorization flow: a bound read admits
its objects through its root and never consults the store. The write path's
`metadata.json` reads (`write_table_open`, `commit_append`) are plain
fetches: a write session asks the catalog afresh and reads what it names.
Rows, plans and digests do not depend on the setting (I2): the stored bytes
are the provider's, or the provider's 304 says so.

**Pinned by.** In the Rust core (`reuse/validate_tests.rs`, in the order
spec 21 §6.3 sets, then the rest):
`validated_reuse_fails_closed_when_the_provider_revokes_between_statements`,
`validated_reuse_denies_a_single_object`,
`validated_reuse_never_crosses_sibling_roots_or_credentials`,
`validated_reuse_errors_when_an_object_is_replaced_after_validation`,
`full_body_answer_to_a_ranged_probe_is_unqualified_not_reused`,
`reuse_store_evicts_by_byte_cap` (`reuse/store_tests.rs`) and
`reuse_off_reproduces_the_baseline_request_counts`, with
`reuse_off_reads_metadata_json_by_a_get_never_from_the_block_cache` as its
mate for the pointer's target; then
`a_stored_object_is_served_only_after_its_one_byte_validation` (spec 21
§6.1's probe: a signed GET, `bytes=0-0`, `If-None-Match`, never a HEAD),
`a_replaced_object_is_fetched_again_and_replaces_its_entry`,
`an_object_the_provider_no_longer_has_is_not_found_and_dropped`,
`a_range_the_object_cannot_satisfy_drops_the_entry_and_refetches`,
`a_probe_answered_with_another_range_is_unqualified`,
`a_206_with_another_body_than_the_byte_it_asked_for_is_unqualified`,
`a_failed_provider_raises_and_the_entry_stays`,
`a_probe_to_an_unreachable_provider_counts_with_no_exchange`,
`a_probe_the_client_retries_is_one_probe_to_the_ledger`,
`an_object_without_a_strong_etag_is_fetched_and_never_stored`,
`a_replacement_without_a_strong_etag_ends_the_objects_reuse`,
`a_body_that_is_not_the_length_the_probe_named_is_an_error`,
`a_refetch_answered_under_another_etag_is_an_error`,
`a_failed_refetch_drops_the_entry_the_probe_showed_stale`,
`a_validated_read_is_kept_in_the_handles_block_cache`,
`under_validate_a_statement_handle_serves_metadata_json_to_its_second_walk`,
`under_the_statement_scope_only_the_first_scan_asks`,
`only_an_unbound_s3_handle_carries_a_store_authority`; the ledger's export
in `ffi.rs` (`request_stats_export_keeps_each_counter_in_its_field`,
`request_stats_counts_the_validators_events`); the settings and the
jsonb's fields in `gucs.sql` and `request_stats.sql`; and the smoke's
`validate` arm, where every metadata read of every statement is checked
against a model of the store (a held object is probed, an unheld one
fetched whole, an unqualified one fetched whole and never probed, the cap
applied as the store applies it):

- `w14_the_byte_cap_reaches_the_store`: `lakehouse.reuse_max_bytes` set to
  0 makes the next statement three whole fetches and no probe; `RESET`
  makes the statement after the next probe again; the same setting inside
  a transaction acts at once, and its `ROLLBACK` restores the cap; and a
  cap that fits the manifest list and the manifest but not all three
  objects holds those two alone: under it every statement is three whole
  fetches, and the first statement after the cap is raised asks about the
  two and fetches `metadata.json`.
- `w15_the_store_without_the_block_cache`: with `lakehouse.cache_max_bytes_kb = 0`
  a statement's three scans of one table make seven probes. With the
  default block limit they make three, with the same rows and catalog walk.
- `w12_the_validators_contract`: the scripted provider, with an object
  replaced in place, refused, gone, and answered with a full body.
- `w13_way_back` (§9), in the `validate` arm as well: with validation on,
  every way back to the defaults leaves a statement whose metadata reads
  are probes and whose shape is the defaults'.

**Parallel plans.** Observed (2026-12-06) on both faces with
`lakehouse.reuse_metadata = validate` and the store warm: on the
twelve-file table of the smoke's world against the smoke's origin, which
answers a probe with 304, and on the six-file table of the parallel
fixtures against theirs, which does not honor `If-None-Match`. Evidence:
emulator or fixture for request behavior (in-process loopback origin);
local runtime for the plan shape and the workers launched (PostgreSQL
20devel, release build with assertions, arm64 Darwin). The request counts
are the record; no timing is claimed.

With 2 workers launched, and with 4 allowed (2 launched on the foreign
face, 3 on the managed one), the parallel statement's metadata traffic
was the leader's one walk and nothing more: two catalog requests, and one
probe per object (four on the twelve-file table: its `metadata.json`,
manifest list and two manifests), the same as a serial statement's. The
workers read data files from the leader's exported plan
([spec 22](22-managed-vs-fdw-shapes.md)): with the leader opted out of
reading, that statement's 36 data ranges were the workers' and no metadata
read accompanied them. So no worker reads a metadata object. A worker
never plans: it imports the leader's plan and opens the data files it
names, so the store of its own process is neither asked nor filled; there
is no plain fetch to make. Pinned by one assertion in each parallel
fixture (`fdw-parallel-check.py`, `managed-parallel-check.py`): in one
session a serial statement fills the store, then a parallel statement with
workers launched makes exactly the leader's two GETs per object (a probe
answered 206, then the read behind `If-Match`), and nothing more. Still
not exercised: a worker's own handle meeting a stored metadata object,
which no plan asks of it.

**Measured.** Same drill, same origin, `lakehouse.reuse_metadata` the only
difference: arm on has `lakehouse.reuse_scope = statement` and
`lakehouse.skip_file_head = on` with it off, arm validate the same two with
`validate`. The arms were measured in pairs in one backend, which arm goes
first alternating, 7 pairs, 10 ms emulated per request, FDW face (the
managed face's counts and bytes are identical, and its medians are within
12 ms of these, except the validate arm of W3, 31 ms lower). Every reuse
setting is set explicitly in both arms. Requests are identical on both faces and
across pairs, and so are the results. Latency is client wall time in
milliseconds. Evidence: emulator or fixture for request behavior; local
runtime for SQL results. The machine was shared, its load average 8 to 13
during the run; the pairing shares that between the arms, and the request
counts and bytes are the oracle here.
[Paired receipt](modules/fixtures/reader-reuse-validate-paired.json),
measured on the commit of an identical patch before the branch's rebase
(§8).

| Workload | Requests on | Requests validate | Metadata bytes on | Metadata bytes validate | Median on, ms (min–max) | Median validate, ms (min–max) |
|---|---:|---:|---:|---:|---|---|
| W1 short read, one scan | 8 | 8 | 3,364 | 0 | 122.5 (103.7–126.2) | 120.4 (117.9–124.6) |
| W2 three scans of one table | 8 | 8 | 3,364 | 0 | 123.4 (104.8–127.0) | 114.2 (99.0–126.5) |
| W3 twelve-file scan, one scan | 42 | 42 | 5,463 | 0 | 641.5 (602.7–661.4) | 643.0 (587.8–663.6) |
| W8 function and two subqueries | 16 | 16 | 6,728 | 0 | 197.6 (190.8–205.6) | 202.0 (192.1–210.1) |
| W9 two warehouses, two scans | 16 | 16 | 6,748 | 0 | 202.5 (199.1–208.4) | 205.1 (196.7–212.6) |

"Metadata bytes" are the bodies of the `metadata.json`, manifest-list and
manifest responses a statement received, whole or by a probe. Catalog
requests (111 to 245 bytes a statement) and data bytes are identical in the
two arms.

What this establishes:

1. **No stored object is fetched whole.** In the validate arm every metadata
   read is a probe answered 304: 3, 3, 4, 6 and 6 per statement, one per
   object per walk, and the metadata bodies a statement received fell from
   3,364 to 6,748 bytes to none. The product ledger agrees on every
   workload: `validate_gets` equals the probes, `validated_reuses` the
   same, `whole_gets` 0, and `range_gets` counts each probe as a ranged
   read.
2. **No request is saved.** Every workload issues the same count in both
   arms, 8, 8, 42, 16 and 16, and the medians differ by at most 9.3 ms on
   the FDW face and 23.1 ms on the managed face, inside the spread of the
   samples: on the FDW face each arm's least and greatest sample lie 6.8 to
   75.8 ms apart (on the managed face 13.1 to 86.8 ms). At 10 ms per
   request there is no round trip to remove, and the bytes removed are a
   few kilobytes on loopback. The saving this mode claims is in bytes
   transferred and in parsing, neither of which this fixture prices: the
   parse time is not measured here, and this receipt makes no latency
   claim.
3. **The walk is unchanged**, in the receipt and in the drill's `validate`
   arm, which CI runs and whose probes run with validation on: the catalog
   is asked once per walk in both arms. After another engine's commit the
   first statement fetched the new `metadata.json`, manifest list and
   manifest whole and asked about the one manifest the commit carried
   forward; the cursor, ANALYZE, planner-estimate and seventy-cursor probes
   hold as in the on arm, every metadata read among them a probe answered
   304, and every read checked against the drill's model of the store.
4. **The validator's contract holds through PostgreSQL** (the `validate`
   arm's `w12`, one statement each, its counters asserted). With the
   provider replacing the manifest list in place, the statement read the
   new content (no rows) after a 206 and a read behind `If-Match`; with
   the provider refusing the object, the statement failed with the read
   denied and the next one fetched the object again; with the object gone,
   the statement failed not-found; with a full body answering the probe,
   the statement read the plain fetch and the object was never probed
   again.
5. **A cold store is the on arm's walk.** The first statement through the
   store fetched every object whole, as the on arm does, and filled it.

**`root` (planned, opt-in, needs a sign-off as an I1 amendment).** One probe
per table per statement on `metadata.json`; the content-unique objects it
names are then served without requests. This is the mode that cuts request
count for a repeated single-scan statement. The store and the validator
above are its base.

### Scoped range admission

**Design only · 2026-12-13.** Today bound SQL reads stay isolated.
[Module 06b](modules/06b-scoped-read-handoff.md) owns admission and
[21a](modules/21a-instance-ranges.md) owns retained ranges. Extend the
existing Rust lease and owner protocol. Keep PostgreSQL role, mapping,
catalog and statement lifetimes in the adapter. No new cache service,
cross-profile reuse or change to the embedded host API.

```text
current SQL role + mapping + scoped grant
           |
           v
 resolve pin, UUID, root, schema, manifest and deletes   (every open)
           |
           v
 eligible data object? ---- no ---> existing authorized scoped read
           |
           v
 provider check under this handle ---- denial/change ---> stop
           |
           v
 verified lease -> instance ranges -> conditional origin for missing spans
           |             |
           +-------------+---> decode with this scan's projection and deletes
```

1. Start with an explicitly qualified static S3 mapping, exact positive
   snapshot, approved root, matching table UUID, manifest length and a
   provider profile where the grant covers the whole object. Validate the
   current binding, expiry, storage scope and all paths before consulting
   retained data. Metered, range-restricted, vended and unknown profiles
   remain on their ordinary authorized path. Denied or expired admission
   stops before cache access. Never populate this tier with metadata,
   delete objects, unpublished rows or decoded results.
2. Add a distinct, versioned scoped domain to the framed PostgreSQL identity
   in 21a. Bind effective principal, grant generation, storage profile,
   approved root and pin evidence as well as the existing mapping, catalog,
   schema, snapshot and full object coordinates. No credentials or reusable
   grants in IPC, DSM or telemetry. Keep length and strong validator as
   independent checks against the candidate. A block offset alone is
   meaningless. Do not let an alias, role change or same-size replacement
   relax the checks.
3. At first demand for the object on each independent handle, use a signed
   conditional one-byte range against the expected strong validator before
   serving retained bytes. Require an exact 206, matching validator,
   representation, total length and one-byte body. For a cold open, establish
   the generation from trusted pin evidence and a checked first response.
   Require a trusted version or digest-to-validator binding, or an enforced
   immutable object namespace for the life of the pin. A snapshot ID and
   manifest length alone cannot detect a replacement after eviction. When
   that proof is absent leave cross-open reuse disabled. Never accept a
   changed generation as a fresh cache miss under the same pin.
4. Condition every subsequent provider miss on the verified generation.
   Refusal, precondition failure, malformed or incomplete validation, wrong
   length and changed identity fail closed. No retry under a different
   mapping. Distinguish cache failure from provider failure. A missing or
   damaged cache entry permits a conditional origin read under the same
   lease. Never use stale bytes on a provider error. A lost owner cannot
   release the pin. Publish complete validated spans only.
5. Recheck grant lifetime on batch boundaries and stop on revocation or
   cancellation. A provider probe establishes access at the instant of the
   probe. If a profile requires a fresh provider decision for every range,
   keep it outside this policy. Independent workers and subsequent statements
   repeat admission. A handle clone may use its still-live lease. Close or
   abort drops the lease. Disable speculative footer opens unless they go
   through the same admission before touching the object.

**Cost and release gates.** Expect one validation GET per retained object
per independently admitted handle, plus metadata, deletes, uncovered spans
and retries. Count physical attempts separately from successful operations.
No validation for a pruned data file. Test signed loopback cold, warm and
partial reads, a second statement under the same identity, grant revocation
with unchanged credentials, grant rotation, same-length replacement before
and after eviction, malformed responses, owner loss and cancellation.
Check hot and promoted disk blocks, overlapping ranges, worker reconstruction,
and bound versus unbound collisions. Run the PostgreSQL scoped fixture in
both packages. Keep existing embedded and ProximaDB adapter isolation tests.

W5 must add a separately versioned validation-aware q35 receipt before
using this gate. Keep the original serial
[`valid_io`](../../scripts/perf/q35_layouts.py) checks for the original
statement-local profile. They require payload transfer and count every
range as a block-cache miss. Select the new mode explicitly before the
run. Record the owner identity without credentials, tier transitions,
demanded spans, covered bytes delivered, misses, opened objects and
successful probes. Reconcile per-object attempts and bytes with a separate
provider trace. A warm positive control must serve nonzero retained payload
with exactly the expected probes, even if a query also fetches other data.
Reject a missing probe, a fabricated hit, a double-counted promotion or
a receipt from the wrong profile. Keep denial attempts separate from
successful response counters.

**Offline range reconciliation · 2026-12-13.** W5 defines the
[validated warm profile](../../scripts/perf/q35_layouts.md#reconcile-one-validated-warm-sample-offline)
for one ordered serial positive control. The checker compares predeclared
demand and retained intervals against observed serving tiers, the two
server ledgers, the shipped SF10 result and a separate provider trace.
Compare actual open identities and offsets to the reference. Require
stable per-object coverage, full interval coverage for a hit and totals
within each ledger's numeric range. Keep per-open checks independent
even on the same immutable object. Qualification still requires live
demand, admission and provider capture. The synthetic mutations only test
the checker. Ordinary statement-local evidence uses the original gate.

At the same pinned q35 layout, compare a cold owner, a prewarmed owner and
reuse disabled. Freeze the build, catalog, effective settings, statistics,
worker count and SQL. Require equal result bags, recorded provider checks,
no repeated covered payload beyond validation and an independently reconciled
byte ledger. Target a warm median within 10% of the comparable unbound arm.
Meeting that time target alone cannot demonstrate a cache hit. Retain the
current default until denial, replacement and provider evidence pass.

### Range delivery accounting (2026-12-13)

W5 first instruments the common reader. Charge one hit and the returned
range length at the requester when a handle block or a complete retained
range satisfies a read. Handle counts exclude whole-object metadata.
Memory and disk cover private and instance reuse. The serving owner tags
the original tier before promotion. A promoted range counts once as disk,
and a subsequent resident read counts as memory. Truncated or unrecognized
tier replies miss. Older owners can decline the tagged operation and the
reader falls back to the authorized origin. No cache keys or grants change.

These are range deliveries, including read-ahead and overlapping requests.
They cannot measure unique object coverage or downstream tuple consumption.
Publication, copying and promotion add no delivery. `validation_probes` counts
logical retained-data checks attempted and `validated_objects` counts their
successes, including separate opens of the same object. The origin ledger
still includes completed probe traffic. Wire retries and denials need a
provider trace. Read the [SQL counters](02-sql-surface.md#parquet-range-delivery-2026-12-13)
in a quiescent window. A [local fixture](modules/fixtures/cache-delivery-v1.json)
checks workers and independent connections. The per-object q35 qualification
above remains a separate gate before W1. No change to bound read eligibility.

## Measuring validation age on retained Parquet data

A new handle still checks the object with the provider. To study the cost of
repeating that check, set `lakehouse.validation_age_shadow = on` on a
dedicated PostgreSQL connection. Read `SHOW lakehouse.validation_age_stats`
before and after a query and difference the JSON counters. PostgreSQL enables
the study per backend with a superuser-settable GUC, off by default. Use one
effective principal per study and serial execution for a complete query
measurement. Parallel workers have independent counters. Assigning the GUC
starts a fresh study or detaches it. A disabled study returns `{}`. In a
Rust host attach one `ValidationAgeShadow` to a `ReaderCache` view with
`with_validation_age_shadow`; reuse the view across openings in one
authorization domain and read its `stats()`. Python exposes the same study through
`ReaderCache(..., validation_age_shadow=True).validation_age_stats()`. A new owner or study starts
without observations. When a view also carries a serving grant, the shadow
study takes precedence. It sends every ordinary validation probe. Compare
with a separate serving view to measure realized request savings.

Version 1 covers attempted provider validation probes on retained Parquet
data. The two independent windows start at the beginning of each successful
probe that would have renewed that window. A hypothetical hit never extends
the deadline. At exactly 300 or 600 seconds the corresponding window is
expired. The key uses the reader's existing range identity plus the expected
strong validator and length. The first observed probe for a generation
establishes the baseline. Ordinary reads, manifests, HEADs, catalog
requests and handle-local hits are outside the denominator.

`probes` and `failures` are real observations. `hits_300s` and `hits_600s`
count successful probes that each hypothetical window would skip.
`conflicts_300s` and `conflicts_600s` count in-window attempts for which the provider
reported denial, object absence or a refused condition (HTTP 412), or a
complete response proved a different length or strong validator.
`inconclusive` counts other failed attempts, including cancellation before
dispatch, abandonment of an in-flight request, transport errors and incomplete
response proof. An observer attached when the probe starts records the attempt
exactly once, including when the host drops the pending read.
They earn no hit or conflict credit. Every failure discards both anchors. Overlapping samples
that cannot use the preceding completed observation clear both windows and
increment `overlaps`. The observer drops its history when a new key would
exceed 4,096 entries and increments `capacity_resets`. No keys, credentials
or validators leave the observer. Hits are a counterfactual request count;
query latency and charged dollars require separate measurements.

### Host validation max age

The shared reader defines a **300-second fallback**. A host can set its own
default, and an invocation can override that default. Zero requires a fresh
provider check at each independent opening. The interval is non-sliding.
Only a successful conditional body GET that verifies the expected strong
validator and object length starts a new interval, anchored at dispatch.
A cache hit and a catalog refresh leave it unchanged. At the boundary the
proof is expired. A host grant's own expiry always caps reuse.

A trusted Rust host gives the current caller a view with
`ReaderCache::with_validation_grant` after authorizing the principal and
enrollment. Use a new `ValidationGrant` for each principal and grant generation,
set its deadline from the remaining authorized lifetime and deliver revocations
through `revoke()`. The host must be authoritative for access over this
interval or explicitly accept the corresponding revocation lag. Keep validating
the caller through the recorded stream's authorization callback.
Only a catalog-bound recorded S3 Parquet data read with an independently
supplied per-file validator can use this view. The key binds its route,
enrollment, credentials, table, snapshot, schema, object, length and expected
validator. A different grant starts with an empty set of confirmations.
Each grant keeps up to 4,096 file confirmations using the same bounded
index as the instance record. A new file at capacity displaces just the
least recently recorded confirmation. Recording order can differ from
dispatch order. Expiration still uses dispatch time. A hit moves neither
the eviction position nor the deadline.
A refused live authorization, including a changed generation, retires the grant
across its views. A failed bound data read or an abandoned conditional check
also retires it. Missing bytes still
come from the conditional origin. Neither data nor access grants are put in
telemetry. Metadata, deletes, and the catalog's current-head policy retain
their own checks.

Rust and ProximaDB hosts can select `ValidationMaxAge::resolve(host, invocation)`.
Embedded Python accepts `ReaderCache(..., validation_max_age=seconds)`,
`cache.with_validation_max_age(seconds)`, and
`cache.with_validation_grant(grant)`. The two view constructors share the byte
budget. PostgreSQL exposes `lakehouse.metadata_validation_ttl_sec` with ordinary
system, role, session and transaction-local settings. Its default comes from
the same core constant. The ordinary FDW and managed adapters have no
host-issued data access lease. On them the setting decides how long a check
of table metadata counts ([§6](#checks-that-count-for-a-while--2026-12-24)), and selects the additional
`hits_configured` and `conflicts_configured` window in the optional study;
provider checks of data still run. A numeric preference alone never authorizes
cross-statement reuse of data files. *(Amended 2026-12-27: a superuser may, for
the whole server or a role, with `lakehouse.parquet_validation_ttl_sec`, off by
default, [§6](#checks-of-data-files-that-count-for-a-while--2026-12-27).)*

[Core policy and grant](../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/validation_lease.rs) ·
[SQL setting](02-sql-surface.md#validation-max-age)

**Admission.** An Iceberg
snapshot identifies its files; an enforced immutable namespace or trusted
version binding establishes their identity across opens. Neither establishes
that the next caller still has body-read access. Before omitting any probe,
require an explicit host grant for this object and principal, a grant
generation and expiry, and either revocation delivery or a deployment policy
that accepts the specified authorization lag. Bound reuse by the earlier of
grant expiry and the fixed maximum age. A changed grant, scope, object or
pin requires fresh admission. Use 600 seconds only where the
grant contract allows it and observed revisit intervals justify it. Continue
resolving the current catalog pointer under its own policy. The shadow
counters never authorize a read.

**A commit inside the window.** For a current-head scan, the next statement
resolves the catalog pointer even one second after the last scan. *(Amended
2026-12-22: unless the backend kept the table's answer within
`lakehouse.catalog_table_ttl_sec`; with that setting at zero it always does.)* A reader
already pinned to snapshot S1 keeps S1. If the head now names S2, follow
S2's metadata, manifest list and delete membership. An immutable manifest
that S2 carries forward can supply cached bytes after its applicable access
and identity checks. A new manifest or data file needs its own read. An
unreferenced file appearing in storage does not publish a snapshot. Never
reuse S1's assembled scan inventory as though it were S2's.

On the current automatic S3 path, the first observation of qualified manifest
bytes fetches the body. A later independent opening can still send a one-byte
GET for that body. `reuse_metadata = off` turns off cross-statement metadata
reuse and can fetch the full body again. *(Amended 2026-12-24:
`lakehouse.metadata_validation_ttl_sec` bounds how long a successful check is reused,
and within it that GET is not sent, [§6](#checks-that-count-for-a-while--2026-12-24).)* The Parquet shadow
does not change any manifest request. The [append fixture](../../src/test/lakehouse/fixtures/reader-reuse-smoke.py)
exercises a catalog commit that carries one manifest forward and adds another.

In a serial stock-FDW study on the same SF1 and SF10 tables as the
source rig, a web-sales/date join reached 4 and 28 data validation probes
per execution. An immediate repeat fell inside both windows for every
probe. A revisit after 310 seconds fell inside only the 600-second window
for every probe. All six results matched their source digests. The interval
was chosen to distinguish the windows. Production revisit frequencies,
provider revocations, and realized savings require separate evidence.
[Development receipt](modules/fixtures/validation-age-sf1-sf10.json).

## Validation transport and switch · proposed 2026-12-17

**Status: design, not implemented.** Two settings are proposed; both keep I1–I4
as written until the owner decides, and both default to today's behavior
(I4). The measurements below are the SF10 rig's (`c13b9d8256c`, dynamic
arm, 103 queries); the prices are S3 Standard's published list prices at
design time (GET and HEAD $0.0004 per 1,000 requests; LIST $0.005 per 1,000
requests, 1,000 keys per page; data transfer within a region at no charge) and
must be re-verified before any default moves. Garage, the rig's store, has no
request price, so on the rig the transport choice is a latency choice only.

### What a probe proves, and what it costs

Cross-statement reuse validates before it serves (R3): a handle's first read
of an object it did not read itself costs one provider request under its own
credentials, and the stored bytes are served only on that request's answer.
*(Amended 2026-12-24: within `lakehouse.metadata_validation_ttl_sec` the answer to an
earlier request serves for manifests and a uniquely named `metadata.json`,
[§6](#checks-that-count-for-a-while--2026-12-24).)*
Today that request is a one-byte ranged GET (`auto`) or a 2 KiB `If-Match`
range (`auto_prefix`). It establishes two things at once:

- **P — the proof.** The object is the one the catalog named: length and
  strong ETag as expected, and a body (one byte, or the prefix) from it.
- **A — the access decision.** The provider answered this handle's
  credentials for this object's body (I1). A 304 can be produced before the
  body's permission is checked (`reuse/validate.rs`: no reliance on 304), so
  a conditional request proves P but not A; a `HEAD` proves P and not A.
  A `LIST` proves P for up to 1,000 keys per request (key, ETag, size) and
  not A: permission to list a bucket or prefix is not permission to read
  every key under it.

| Request | Price (S3 Standard) | Round trips | Proves P | Proves A |
|---|---|---:|---|---|
| one-byte ranged GET (`auto`) | 1 GET | 1 | yes | yes |
| 2 KiB `If-Match` GET (`auto_prefix`) | 1 GET | 1 | yes | yes |
| `HEAD` | 1 GET (billed as a GET) | 1 | yes | no |
| `If-None-Match` → 304 (`validate`) | 1 GET | 1 | yes | no |
| `ListObjectsV2` | 12.5 GETs per page | 1 per page | yes, per key | no |

On price, the ETag routes save nothing: a `HEAD` costs what the GET costs.
The only cheaper request is `LIST`, by 12.5 GETs per 1,000 keys, and it
buys that with A.

### The two settings

**`lakehouse.reuse_validation`**, enum `on` (default) | `off`, `PGC_SUSET`.
With `on`, every reuse path validates exactly as today (R3, I1). With
`off`, stored bytes are served without the probe — metadata objects through
the metadata store, data ranges through the private pool and the instance
cache — and a cold miss is fetched and kept as today without any later
check. The catalog pointer is still re-read every statement *(amended
2026-12-22: unless the backend kept the table's answer, §4, "Table answers
across statements")*. This is the
administrator's explicit waiver of A (and of P against a replaced object):
it is correct only where the catalog's authorization of the snapshot is the
authority and objects are immutable as Iceberg requires. R1 still holds (a
key not yet read in the handle is a miss and reaches the provider). The
delivery statistics gain `validation_waived`, the count of serves that would
have probed under `on` (I3); the probe counters read zero.

**`lakehouse.reuse_validation_transport`**, enum `get` (default) | `list`
| `auto`, `PGC_SUSET`, read when `reuse_validation` is `on`.
`get` is today's one request per object per handle, probes in parallel
under the existing concurrency settings. `list` replaces the per-object
probes of a handle with one `ListObjectsV2` per page per object prefix,
matching the needed keys by name and comparing ETag and length per key; a
key absent from the page, or a page that does not cover it, falls back to
the per-object GET for that key alone. `auto` chooses between the two from
what the cache already knows before the first probe is sent: the number N
of objects the handle must validate (its plan's objects the cache holds and
this handle has not yet proven) and the prior key count K per prefix, which
the cache records from the last listing it made.

Decision for `auto`: use `list` for a prefix when N ≥ 12.5 × ⌈K / 1,000⌉
(the listing is cheaper than the GETs it replaces) and K is known; use `get`
otherwise, and for every prefix whose prior is missing. The rule favors
`get` when in doubt: it is the route that proves A.

`list` rests on a deployment assertion the administrator makes by choosing
it: whenever a principal may list a prefix, it may read every key under it
(bucket- or prefix-scoped authorization, as on Garage or a single-tenant
store). The assertion is recorded in the receipt and telemetry alongside the
transport used, so a dataset that cannot make it never runs `list` by
accident. It is not made by default.

### Thought experiments

A handle's probes run under the configured probe concurrency P; the round
trips are ⌈N / P⌉ for `get` and ⌈K / 1,000⌉ per prefix for `list`. Per
query at SF10 (analyzed `smoke10`): cold 71 probes, warm 47; one prefix
per table touched, K ≈ N (one snapshot).

| Workload | N per handle | K | `get`: price, round trips | `list`: price, round trips | Cheaper | Fewer round trips | A proven |
|---|---:|---:|---|---|---|---|---|
| SF10 query, 1 table, warm | 47 | 47 | 47 GETs, ⌈47/P⌉ | 12.5 GETs, 1 | list, 3.8× | list (P=8: 6 → 1) | get only |
| SF10 query, cold | 71 | 71 | 71 GETs, ⌈71/P⌉ | 12.5 GETs, 1 | list, 5.7× | list (P=8: 9 → 1) | get only |
| SF100 scan of one large table | ~300 | ~300 | 300 GETs, 38 | 12.5 GETs, 1 | list, 24× | list (P=8: 38 → 1) | get only |
| dimension lookup, few files | 5 | 5 | 5 GETs, 1 | 12.5 GETs, 1 | get, 2.5× | equal | get only |
| table with 5,000 keys under its prefix (old snapshots kept), query touches 20 | 20 | 5,000 | 20 GETs, 3 | 62.5 GETs, 5 | get, 3.1× | get (P=8: 3 → 5) | get only |
| join of 8 tables, 12 files each | 96 | 12 each | 96 GETs, 12 | 100 GETs, 8 | equal | list (P=8: 12 → 8) | get only |

Reading: `list` wins on price once a handle touches more than about thirteen
objects per prefix page, which is every SF10 and SF100 scan and no small
lookup; it wins on round trips whenever N exceeds P. The prior count K keeps
`auto` from listing a prefix with many more keys than the handle needs. On
the rig the price column is void (Garage) and only the round-trip column
remains: the warm SF10 pass would send 103 listings instead of 4,789 probes.

### Recommended, and the alternatives

| Choice | Recommendation | Why |
|---|---|---|
| `reuse_validation` | `on` by default; `off` offered as the explicit waiver | I1 is the law (§3); the waiver is the owner's to make per deployment, and the counters show when it is in force (I3) |
| transport default | `get` | the only route that proves A; it is also cheaper than `list` for the small-N lookups that dominate OLTP-shaped work |
| transport at scale | `auto` once measured; `list` explicitly for single-tenant stores | the price and round-trip gains at SF10 and SF100 are the whole point of a cache; the deployment assertion must be made knowingly, which `auto` with a logged decision allows |
| `HEAD` for ETag | rejected | same price as the GET, proves no A, returns no bytes: dominated by `auto` |
| `If-None-Match`/304 as default | rejected (stays as `validate`) | can precede the body's permission check (§6) |
| `LIST` as default | rejected | proves no A; costs 2.5× the GETs for a 5-file lookup |
| the prior count from the cache | recommended | K is already known to whatever listed last; the rule is one comparison, hysteresis-free because K moves only when files are added |

**Not in this design, measured next.** A probe that is also the read: the
Parquet footer is a suffix range every handle fetches once per file, so a
probe of the last N bytes under `If-Match` validates and fetches the footer in
one request, removing one GET per file per handle on the `get` route whenever
the footer fits N. It changes which bytes a probe returns and belongs with
the M2 measurement matrix, where the rig's per-file footer sizes decide N.

### What the implementation must keep

- I2: rows, plans and digests do not depend on either setting; the smoke's
  `default` arm checks both at their default from the default source.
- I1 on the `get` route and on every cold miss; the waiver is visible in
  `pg_settings`, the delivery statistics and the receipt.
- R3's refusal paths unchanged: 401 and 403 fail closed and drop the entry,
  404 drops and raises, a changed object is re-fetched whole.
- `list` never widens a handle's reach: a key the plan does not name is
  never requested or served because a listing returned it.
- The counts that prove each claim (I3): probes by transport, pages,
  fallbacks, served-without-probe under the waiver.
- Every setting defaults to today's behavior (I4); the owner moves the
  transport default from `get` to `auto` on the measurements of M2, not here.


## 7. Original exclusions, superseded for private spill on 2026-12-13

Data-byte reuse across statements (spec 21 Slice D; the store and validator in
§6 are its base), a disk or cross-backend cache, caching catalog credentials
across statements, fetching manifests concurrently, and a transaction-wide
observation under REPEATABLE READ.

## 8. Evidence index

- Baseline, slice 0:
  [reader-reuse-before.json](modules/fixtures/reader-reuse-before.json)
- Slice 1, statement scope:
  [paired receipt](modules/fixtures/reader-reuse-scope-paired.json)
- Slice 2, manifest-length open:
  [paired receipt](modules/fixtures/reader-reuse-length-paired.json),
  measured on the commit of an identical patch before the branch's last rebase
- Slice 3, the `validate` mode: [paired receipt](modules/fixtures/reader-reuse-validate-paired.json),
  the on arm against the validate arm, measured on the commit of an
  identical patch before the branch's rebase (the `source_sha` the receipt
  records names that commit, which is not in the delivered history); its
  request and byte counts reproduce on the rebased branch; the `root` mode
  is pending.
- The defaults (§9):
  [paired receipt](modules/fixtures/reader-reuse-defaults-paired.json),
  the off arm set explicitly against the defaults, measured on the commit of
  an identical patch before the branch's later rebases
- The way back to the defaults and the `default` arm's premise (§9): the
  smoke's w13 and its `default` arm, both in CI;
  for `lakehouse.catalog_config_ttl_sec`, `fdw-dynamic-stats-check.py`'s four
  ways back, in CI
- A table of 56 small files, scanned once and twice (§9):
  [paired receipt](modules/fixtures/reader-reuse-many-files-paired.json);
  the drill's own premise check and its no-probe assertion, in CI

## 9. The defaults (2026-12-06)

`lakehouse.reuse_scope` is `statement` and `lakehouse.skip_file_head` is `on`
in a session that sets neither. The owner decided this on the evidence
below. A session that wants the earlier behavior sets one or both off.

`lakehouse.catalog_config_ttl_sec` defaults to 600 seconds, preserving the
2026-12-17 decision based on the
[receipt](modules/fixtures/catalog-request-budget-2026-12-17.json) of §4,
where 21 statements made 153 configuration requests before and none after,
the same load-table requests and the same rows. It adds no request while a
table's route is unchanged; a 404 under a kept configuration costs one more
load-table request (§4). A
session disables it with zero. Its ways back to the default — `RESET`,
`SET ... = DEFAULT`, and the end of a transaction that set it off locally,
by a rollback or by a commit — are each held to an empty memory that is in
use again on the next plan (`fdw-dynamic-stats-check.py`, in CI); the
smoke pins it off in every arm through `SETTINGS`, so the paragraphs below
cover the two older settings only.

Three ways back need no restart, and each must return to the defaults in the
core as well as in the setting: `RESET`, `SET ... = DEFAULT` (one path in
the server), and the end of a transaction that set them locally, by a
rollback or by a commit. The smoke sets both settings off, takes each way,
checks that `pg_settings` shows both back at their default from the default
source, and holds the statement that follows to the defaults' shape (w13).
Inside each transaction it also runs a statement and holds it to the shape
with both off, so the local settings are known to have reached the core. A
hook that stopped short of the default would leave the setting reading
`statement` and `on` while the core still shared nothing and sent a HEAD;
nothing else in the repository would notice.

A hosted backend takes the defaults from the C side. PostgreSQL runs a
setting's assign hook with its boot value when the variable is defined
(`InitializeOneGUCOption`, from `define_custom_variable`, inside the
module's `_PG_init`), so the core holds the C default before the backend's
first statement, whatever a session later sets or never sets. The core's own
initial values are the same defaults for a reader that embeds the crate
without a host, which today is its tests; for such a reader this decision
changes behavior too. Two Rust tests pin those initial values on a thread
that never ran a setting.

The smoke's `default` arm sets nothing. It first checks its premise where
PostgreSQL keeps it: `pg_settings` must show both settings, and
`lakehouse.reuse_metadata` beside them (§6), at their default from the
default source, so that neither a role's nor a database's setting nor the
configuration file is supplying what the arm claims to leave alone. The arm
is then held to the `on` arm's shape.

What the decision rests on:

1. **Every request costs.** A GET or a HEAD is a billed request, and the
   measured pipeline latency was 14 to 26 ms per request on loopback and on
   the LAN alike, wall time following request count in every placement (spec
   21 §14.4).
2. **Repeated scans are expensive.** One q9 plan opened its eight
   fact-table objects ten times in one statement (spec 21 §4) and issued
   16 catalog GETs, 16 metadata ranges, 47 whole-object GETs and 81 HEADs:
   160 metadata requests against 513 data ranges once window growth is on
   (spec 21 §5.2).
3. **Neither setting adds a request.** A statement that shares nothing
   issues what it did, and a file opened at its manifest length issues one
   request fewer, the HEAD.
4. **The receipts.** Paired in one backend, 7 pairs, 10 ms emulated per
   request, FDW face (the managed face within a few milliseconds):
   [statement scope](modules/fixtures/reader-reuse-scope-paired.json),
   [manifest-length open](modules/fixtures/reader-reuse-length-paired.json)
   and the table in §5. Against both settings off, the defaults issue
   9 → 8, 27 → 8, 54 → 42, 27 → 16 and 18 → 16 requests on the five
   workloads: 31% fewer on average, unweighted.

[Paired receipt](modules/fixtures/reader-reuse-defaults-paired.json) on the
commit that changed the defaults, 2026-12-06, measured on the commit of an
identical patch before the branch's later rebases: the off arm with both
settings set off, the on arm with the shape the defaults produce, as the
`default` arm asserts. FDW face; the managed face's medians are within
8 ms.

| Workload | Requests off | Requests on | Median off, ms (min–max) | Median on, ms (min–max) |
|---|---:|---:|---|---|
| W1 short read, one scan | 9 | 8 | 117.7 (107.4–123.5) | 103.6 (96.8–112.0) |
| W2 three scans of one table | 27 | 8 | 348.7 (330.1–355.5) | 106.9 (98.7–112.3) |
| W3 twelve-file scan, one scan | 54 | 42 | 693.8 (676.9–705.5) | 535.1 (519.1–546.3) |
| W8 function and two subqueries | 27 | 16 | 347.0 (339.2–364.0) | 205.7 (197.3–210.6) |
| W9 two warehouses, two scans | 18 | 16 | 225.8 (220.6–237.3) | 206.0 (197.9–221.2) |

An unweighted average of the five: 31% fewer requests, 31% less time at
10 ms per request. Latency under an emulated delay is fixture class and
is not a provider claim.

What it does not rest on: a paired run of the new defaults on the SF10
data. That server was out of reach when the decision was taken; the SF10
paired run was taken later, on 2026-12-10, and is recorded below. What the
receipts of spec 21 do say is where the saving is, and where it is not:

- **A statement that scans a table once** has nothing repeated for the scope
  to remove. The SF10 guarded q9 opens each of its files once, with one HEAD
  and two footer ranges: 56 HEADs and 112 footer ranges (spec 21 §3). The
  defaults remove those HEADs and nothing else: 56 of its 1,057 requests
  with window growth on, about 5%; 56 of 9,515 with it off, under 1%
  ([receipt](modules/fixtures/parquet-window-receipt.json)).
- **A statement that scans a table more than once** also loses the repeated
  walks, HEADs, footer ranges and data ranges. In the q9 plan of item 2,
  metadata is 24% of the requests with window growth on and 3% with it off
  (spec 21 §5.2). That is where the scans of one statement share one
  observation (§4). Two distinct scans of a bound table are the exception:
  each makes its own admission, loading the catalog pointer and reading the
  metadata object through a handle of its own (§4; [module
  06b](modules/06b-scoped-read-handoff.md)), so there that part of the walk
  repeats. Until #302 (2026-12-12) each also opened one storage handle of its
  own for the rest of its walk, so the statement lost only the HEAD of each
  open and what a scan it ran again would have asked for a second time. The
  paired run of the defaults below was taken on such builds (`9bcd26425d` on
  the LAN rig, `24e05ad275` on dataserver3). Since #302 the first admitted S3
  scan of a pinned table opens the statement's handle, and a later scan of the
  same table, snapshot, root and connection (bucket, endpoint, region,
  credentials and addressing style) reads from the manifest list onwards
  through a clone (§4; module 06b, "Statement reuse for bound scans"). On the
  shipped q35 over bound tables, at the server's defaults with planner
  statistics `recorded` and parallel workers held to zero, the logical range
  requests fell from 496 to 253 at SF10 and from 100 to 54 at SF1, and at SF10
  the medians of five from 15.38 to 12.00 s on the LAN rig and from
  47.59 to 36.06 s on dataserver3
  ([receipt](modules/fixtures/bound-statement-handle.json); local runtime, a
  before and after of two builds, `37d80308cc` and `301b6b1a2a`; the second is
  known only from the receipt, resolves neither in the repository nor on
  GitHub, and is not the landed #302 `16a59e05f4`; not a pairing of the
  setting). A scan of another snapshot, connection or root, and any scan of a
  metered root, still opens a handle of its own, and so do a recorded open
  (#314), a new key once the statement's map of 256 handles is full (§4), and
  a scan prepared while no statement that shares is running. On a root that is
  not S3, with `lakehouse.reuse_scope` off, or in a parallel worker, which
  runs the leader's exported plan with scopes of its own (§4), a bound scan
  reads each object through a handle of its own.

The tooling for that paired run is in the tree:
`scripts/perf/lakehouse_perf.py --qualification-set q35-reuse-defaults`
pairs the pinned q35 with both settings set off against the defaults and
holds each attempt to result parity, to one plan in both arms and to the
HEAD the manifest-length open sends or saves
([how it runs](../../scripts/perf/README.md#compare-the-two-reuse-defaults-on-q35));
until 2026-12-10 it had run only against the reader-reuse smoke's loopback
origin. The paired run on the SF10 data was taken on that date, and nothing
above rests on its outcome.

**Taken, 2026-12-10.** The pair ran on the LAN rig's SF10 and SF1 data, with
the server on a WSL2 workstation and the three tables attached as bound
tables at exact snapshots: [SF10 receipt](modules/fixtures/q35-reuse-defaults-sf10.json),
[SF1 receipt](modules/fixtures/q35-reuse-defaults-sf1.json) and the
[host record](modules/fixtures/q35-reuse-defaults-host.json) that names the
host, the build and the route. In both profiles the two arms recorded one
plan between them and the reference result in every attempt, and the HEAD
predicate held in all six attempts of each arm.

The plan runs each of its five scans once (`lakehouse.agg_pullup` is on; the
analyzed plans show one loop per scan in both arms), and `catalog_sales` and
`date_dim` are each scanned twice. On that build, before #302, two bound
scans shared nothing, so the ledgers of the two arms differ in the HEADs
alone: the same range, whole-object and stream GETs in either arm (2,016, 22
and 5 at SF10; 248, 10 and 5 at SF1) and five catalog loads in either arm,
one per scan. The defaults' whole effect on this statement's requests is the
HEAD of each open: one for each of the 55 files that each `catalog_sales`
scan opens, one for each `date_dim` scan and one for `item` (six files per
`catalog_sales` scan at SF1).

| Profile | HEADs, off → defaults | Median off, s (min–max) | Median defaults, s (min–max) |
|---|---:|---:|---:|
| SF10 | 113 → 0 | 35.85 (35.64–36.82) | 33.83 (33.62–34.46) |
| SF1 | 15 → 0 | 4.34 (4.23–5.40) | 4.03 (3.87–4.95) |

The HEADs are 113 of the off arm's 2,156 origin requests at SF10 and 15 of 278
at SF1, and the medians of five moved by 2.0 s (5.6%) and 0.31 s (7.1%):
17.9 ms and 20.5 ms per HEAD if the HEADs account for the whole change, inside
the 14 to 26 ms of item 1. The arms also differ in the handles they open,
which no ledger counts: with the scope off a handle per object, with it on two
per scan (module 06b). The bytes read are the same in the two arms. This is
local runtime on a LAN (RULES §10): the counts are the server's own ledgers
per attempt and the times are medians of five after a warmup, not a provider
claim. The bound read profile accepts cleartext only on https or a numeric
loopback host and the rig is cleartext on the LAN, so the server reached the
rig's catalog and object store through loopback TCP forwarders on the same
host. The run shows what the second bullet of the list above says of two
distinct scans of a bound table before #302: the repeated walks stayed and the
statement lost the HEAD of each open. No scan runs again in this plan, so on
that build there was nothing else to save.

**Taken on dataserver3, 2026-12-10.** The same pair ran on the other named
host profile, with PostgreSQL, the catalog and the object store all on
dataserver3 and the store read over the host's own loopback:
[SF10 receipt](modules/fixtures/q35-reuse-defaults-dataserver3-sf10.json),
[SF1 receipt](modules/fixtures/q35-reuse-defaults-dataserver3-sf1.json) and
the [host record](modules/fixtures/q35-reuse-defaults-dataserver3-host.json).
Both passed as above: one plan, the reference result in every attempt, the
HEAD predicate in all six attempts of each arm, and ledgers identical to
the LAN run's, the arms differing in the HEADs alone.

| Profile | HEADs, off → defaults | Median off, s (min–max) | Median defaults, s (min–max) |
|---|---:|---:|---:|
| SF10 | 113 → 0 | 77.29 (76.96–77.58) | 71.11 (70.80–72.03) |
| SF1 | 15 → 0 | 8.49 (8.37–8.53) | 7.66 (7.59–7.84) |

The medians of five moved by 6.2 s (8.0%) and 0.83 s (9.8%): 54.7 ms and
55.6 ms per HEAD on the same reading, where the LAN run paid 17.9 ms and
20.5 ms, above the 14 to 26 ms per request of item 1. The two runs differ in
build and in route, so each figure is its own run's and the two are not a
comparison of hosts; and where the store keeps its data is what the host is,
not a shown cause. On this host the store's data is on the system volume, a
rotational logical volume, on the same machine as the server. Local runtime on
one host (RULES §10): the server's own ledgers per attempt and medians of five
after a warmup; not a provider claim.

What changes for a session that sets neither:

- Every scan of a table inside one statement observes one snapshot (§4).
- **A file whose stored length differs from its manifest's
  `file_size_in_bytes` is an error** on both faces, where it was read after
  a HEAD (§5). The open fails when the file is opened, so at execution: a
  scan, `EXPLAIN ANALYZE`, `ANALYZE`, a managed `DELETE` or `UPDATE` and a
  cursor's fetch all fail, a plain `EXPLAIN` succeeds, and a cursor first
  returns the rows that precede that file. The message names the file and
  both sizes, `lakehouse: could not open task 2
  (s3://warehouse/…/data-3.parquet): storage decode error: parquet: object
  size 2262 differs from the manifest's 2263 (…/data-3.parquet)`, with
  SQLSTATE 58030; `ANALYZE` of a foreign table raises 22000. A declared
  length of zero fails as shorter than a footer, a negative one as not a
  byte length. Tables whose writers record the exact size are not affected.
- **A bare `count(*)` on a foreign table still answers from the manifest**
  while a scan of that table fails, as it does for any file that cannot be
  read: the count is true to the manifest. On a managed table `count(*)`
  scans, and fails the same way.
- **The way back:** `SET lakehouse.skip_file_head = off` reads the table
  after a HEAD again; `SET lakehouse.reuse_scope = off` gives each scan its
  own walk again, from the one catalog answer its statement keeps
  ([§4](#4-slice-1--statement-scope-implemented)).

Tests whose subject is not the reuse settings set them off where they
assert the earlier request sequence, so that each keeps testing what it was
written for; `origin-stats-check.py` also has a block for the defaults,
against the fixture servers. The smoke sets every reuse setting explicitly
for the workloads of every arm but `default`; on the way back it sets the
two of this section off only to return to the defaults. #172's parallel
fixtures set neither where they check the defaults: a parallel statement's
leader loads the table once and no process sends a HEAD, on both faces;
with the scope off it loads once too, and each scan reads the metadata (since
2027-01-01; before, each scan loaded); and with `skip_file_head` off in a
leader that opted out of reading, the workers send one HEAD per file, on
the leader's setting.

### A table of 56 small files, scanned once and twice

`src/test/lakehouse/fixtures/reader-reuse-many-files.py` reads one table of
56 small files, on both faces, with both settings off and with the
defaults. One statement scans it once: the guarded q9's shape in how often
it opens a file, once, and in nothing else, so only the HEAD of each open
can go. Another scans it twice, so that the second scan's walk, footer
ranges and data ranges can go too, and the HEAD of every open in both
scans. Each file holds one group of ten rows, so both are fixture class:
on a table whose data ranges dominate, metadata is a much smaller share of
the requests, and so is the saving. CI holds both arms of both statements
to their exact counts. Before anything runs, and again before each of its
`default` samples, the drill checks that all three reuse settings are at
their default from the default source, as the smoke does; neither arm sends
a probe.

[Receipt](modules/fixtures/reader-reuse-many-files-paired.json) on the
commit that renamed the drill, 2026-12-06: the off arm with both settings
set off against the defaults, 7 pairs in one backend, 10 ms emulated per
request.

| Statement | Arm | Requests, both faces | Median ms, foreign table (min–max) | Median ms, managed table (min–max) |
|---|---|---:|---|---|
| One scan | both settings off | 231 | 3272.5 (3205.9–3359.7) | 3314.2 (3272.6–3364.3) |
| One scan | the defaults | 175 | 2476.6 (2436.4–2533.5) | 2480.8 (2404.3–2522.5) |
| Two scans | both settings off | 462 | 6602.4 (6539.1–6690.3) | 6309.8 (5895.9–6656.6) |
| Two scans | the defaults | 175 | 2491.0 (2411.1–2526.8) | 2448.0 (2184.9–2497.0) |

Both faces issue the same requests. On the single scan the defaults remove
the 56 HEADs and nothing else, 24%: the manifest-length open does all of
it. On the two-scan statement they remove 287 of 462, 62%: the 112 HEADs
by the manifest-length open, and the second scan's walk of seven requests,
112 footer ranges and 56 data ranges by the scope. The time saved is the
emulated latency of the requests removed and is not a provider claim.
*(2027-01-01: two scans with the settings off now send 460 requests. The second
scan takes the statement's catalog answer, which saves one configuration and one
load-table request. The receipt was not taken again.)*

## Cache lifetime, denial and reclamation checks

The remote handle is the reuse boundary for the current in-memory
`BlockCache`. The invariant in [spec 21 §2](21-cache-performance-plan.md)
applies to every new handle, including one opening an object another
handle holds. Independently opened remote handles do not share these
`BlockCache` entries, even when their credentials match.
Neither a cached plan nor an object name conveys storage access.

The core tests pin two properties.

- `reopened_remote_cache_requires_storage_authorization` uses a loopback
  HTTP provider. A new handle receives 403 for the whole object and for a
  range. It owns zero bytes. The original handle's clone still hits both
  entries without another GET. Its last drop releases both. This test
  exercises distinct handles. It makes no claim about revocation during
  an existing handle's lifetime.
- `released_scope_reuses_its_full_budget_without_evicting_a_live_neighbor`
  fills an eight-byte cache with two scopes using the same object key.
  The surviving scope is oldest. Closing the last clone of the other
  scope releases exactly four bytes. A new scope can use all four and
  the older neighbor still hits. A copied result outlives the entry and
  is outside the cache's resident payload counter.

### Automatic policy (2026-12-13)

Supersedes the disabled trial below and the historical defaults in
§§6 and 9. Preserve the catalog walk, SQL access checks, membership,
delete planning, exact predicate and provider decision for each object.
Automatic mode checks a one-byte response by default, with the same object
length and S3-style strong validator. With the optional data probe policy
(`lakehouse.range_validation_prefix` or the equivalent reader owner setting),
retained eligible S3 data objects **larger than 2,048 bytes** require the
exact 2,048-byte prefix instead. This is one conditional GET either way.
Discard its body after validation. Metadata has a separate [automatic probe policy](#metadata-proof). Reload changed metadata.
Immutable data requires If-Match
on every miss after the first response, even after eviction. The automatic
path trusts the provider's strong representation identity and never infers
access from a snapshot, credentials alone or an elapsed timer. The older
explicit metadata `validate` mode still requires the qualified 304 behavior
described in §6. The historical smoke's 24-digit synthetic tags exercise
the ordinary per-handle fallback.

- The automatic host policy is installed on PostgreSQL fork and stock
  FDW. An imported worker plan has no grant to the leader's entries.
  Bound reads and delete files retain their existing contracts.
- The private policy's cold tier stores checksummed payloads in a lazily
  opened anonymous temporary file. The instance owner keeps its cold ranges
  on configured directories instead
  ([21a](modules/21a-instance-ranges.md#disk-tier-on-mounts--2026-12-15)). No daemon, reopen after restart or cross-user
  path lookup. Only eviction writes it. Per backend retain at most 32,768
  spans with at most 8 MiB per span. Space remains charged until rotation,
  purge or close. Rotation drops the previous file and offsets. A checksum
  failure or I/O error discards the backing file and yields a pinned miss.
  Unsupported filesystems or insufficient space skip admission.
- The private spool's directory is the process temporary directory. Use
  encrypted storage where required. Separate backend budgets can contend
  for disk.
  See [settings](02-sql-surface.md#automatic-read-policy--2026-12-13).
- Reproduce [these serial controls](modules/fixtures/automatic-reader-20261213.jsonl)
  with `scripts/perf/parallel_window_probe.py --validated` in a private
  PostgreSQL cluster with the extension installed. The initial query uses
  recorded stats, serial execution and the default budgeted read window.
  For twelve synthetic files, the repeat transferred 12 Parquet bytes
  and 3 metadata bytes. Two catalog GETs remained. With just 512 KiB
  validated memory, disabling spill restored 2,887,776 Parquet bytes.
  The changed-projection control first warms label footers, then reads
  scores twice. Discarding entire overlapping disk fills left 2,402,768
  bytes on the final pass. Retaining uncovered extents reduced that pass
  to twelve bytes. Memory-backed temporary directories fall back to
  ordinary reads, covered separately with TMPDIR=/dev/shm.
  Results matched across fork and stock PG19. These are local transfer
  counts. They do not predict a distributed or SF10 speedup.

### Which cache was warm before automatic reuse? (2026-12-13)

The [same-session probe](modules/fixtures/parallel-window-20261213.md) separates
object-server warmth, a statement's live handle and a second execution.
The fork defaults to a 256 MiB per-backend block cache, statement scope and
manifest-length opens. Workers import a plan and open their own handles.
A provider page-cache hit still incurs an HTTP request. The optional
64 MiB metadata validator is off by default and cannot serve Parquet data.
See [spec 21 §6.5](21-cache-performance-plan.md#65-proposed-reuse-of-parquet-data-ranges)
for the independent validation gate. The planned cache directory in spec
15 P2 has no runtime setting in this release.

**Trial, 2026-12-13.** The separate validated range pool is owned by
[spec 21 §6.5](21-cache-performance-plan.md#65-proposed-reuse-of-parquet-data-ranges).
Its default budget is zero. When admitted, Parquet ranges bypass the
handle block cache to avoid duplicate fills. Its one-byte probes share
§6 request counters with metadata validation. A 304 counts one
validated file, even if a subsequent range missed. An authorization
failure counts once under auth failures. Read data bytes and requests
from origin counters, not block-cache hits. The measurements below
use a loopback origin and a serial leader. Workers that import a plan
keep the existing per-open path.
[Probe results](modules/fixtures/validated-ranges-20261213.jsonl)

### Design constraints for a future shared file tier

These are proposed qualification criteria. They change no current setting.

1. Keep one admission and accounting path for FDW, managed tables and
   embedded callers. A serving process partitions an operator budget
   among independent cache owners. Per-request hints can only reduce it.
2. Invalidate lookup visibility first. Discard a stale pending fill. An
   entry held by a reader remains charged until its last pin is released.
   Debit disk occupancy only after confirmed removal. A failed unlink
   cannot create a free slot or block unrelated memory admissions.
3. Check available bytes and inodes on the actual cache filesystem before
   staging a fill. Count outstanding writes against both quota and
   headroom. Under pressure skip file admission and keep valid hits.
   Recovery must permit reuse of the same capacity. Restart cold until
   owner, grant, generation and orphan accounting have been verified.
4. Keep access decisions separate from eviction scores. A denied request
   must never warm data. Any future sharing of immutable ranges requires
   an explicit trust domain, independent provider decisions under I1,
   tenant-specific visibility checks and a new qualification gate. Changing
   a manifest, schema, delete set or row policy invalidates derived
   results even when source bytes are unchanged.

## Retained ranges across independent handles · 2026-12-13

[Instance ranges](modules/21a-instance-ranges.md) extends the automatic
policy for explicit static S3. A worker reconstructs an independent
handle from its checked mapping and validates the retained candidate
under that handle. Recorded direct S3 uses a separate opted-in host
budget and an independent lease on each open. Preserve §4 statement
scope and the per-handle block cache lifetime.

## Superseded · 2026-12-27

Until this date every handle asked the provider about every data file at any
setting (§6, "Data files are checked by each handle as before"; "for data
files … at any setting" in the entry below). That is still so by default. By
the owner's decision of 2026-12-27 a superuser may set an age within which a
check by any process of the server counts ([§6](#checks-of-data-files-that-count-for-a-while--2026-12-27)).

## Superseded · 2026-12-24

Until this date `lakehouse.metadata_validation_ttl_sec` changed no request on an
ordinary PostgreSQL attachment: it only chose a window of the validation-age
study, and "A numeric preference alone never authorizes cross-statement data
reuse" covered metadata too. §6's "one small request per handle" for every
stored metadata object held in every statement. Both still hold with the
setting at zero, and for data files, manifest lists and other names of `metadata.json` at any setting. For a
uniquely named `metadata.json` and manifests the owner decided otherwise on 2026-12-22: at
300 seconds by default a recent check stands for a new one ([§6](#checks-that-count-for-a-while--2026-12-24)).

## Superseded · 2026-12-22

R3's “The catalog pointer is re-read every statement”, §4's “A commit by
another engine in between is seen by the next statement”, the published
reads row of [17](17-anvai-lake-product.md), “An unpinned prepared query
follows the changed ref”, and the REST configuration lifetime's “Neither
setting skips a new statement's table lookup” held for every statement
until 2026-12-22. They still hold with
`lakehouse.catalog_table_ttl_sec = 0`, and the last still holds of the two settings
it names. Since then a backend uses a table's answer it kept within the
age, when no commit of this instance has been sent since; another engine's
commit is seen once the age has passed (§4, "Table answers across
statements").

The same date and reason amend these sentences, which held for every
statement: §4's “Across statements nothing changes: the first scan of each
statement observes the table afresh”, “its first scan of a table loads the
table (or takes the answer its own planning cycle received, below)”, “A
statement over T tables thus makes T load-table requests” and, of a cached
plan run again, “its executor loads afresh and sees a commit made since”;
and §6's “A fresh executor handle still visits the catalog”, “A plan run
again visits the catalog as before” and “For a current-head scan, the next
statement resolves the catalog pointer even one second after the last scan”,
and its “the catalog pointer is re-read by every statement (R3), so another
engine's commit is a plain walk of the objects it names”.

## Superseded · 2026-12-18

§4's “Across statements nothing changes: the first scan of each statement
observes the catalog afresh”, its “The scope holds configurations only: no
table observation and no storage handle enters it, and nothing of it
survives the cycle”, its “What a statement does for itself is unchanged:
its first scan of a table loads the table and reads the metadata and the
manifests afresh”, and §6's “A fresh executor handle still visits the
catalog” held for every statement. Since 2026-12-18 the first statement to
run a plan, in the client message that planned it, takes the load-table
answer of each table its planning cycle loaded instead of asking again
(§4, "From a plan's planning cycle to the statement that runs it"); it
still reads the metadata and the manifests under its own handle.

§4's “The same count through a pulled-up subquery is walked, and so is one
through a view the querying role owns or a security-invoker view: handed
the answer, it takes it at that fetch”, its “a count cursor sees a commit
made in between only when nothing was handed to it”, and its test
paragraph's “A cursor over the same count through a subquery makes one at
DECLARE and none at its FETCH, and does not count that row; run as one
statement, that count makes one load”, and §6's “A scan of a cursor or a
portal that opens at its first fetch, a serial managed scan or a foreign
count, takes that answer then” (#425, the first worded so by #433) held
until #438: the foreign face's sizing declined a trivial count by its
range table, while the count path keys on the FROM clause, so two
equivalent count cursors disagreed. Since then no count the count path
serves plans a statistics walk, and each loads the table at its first
fetch.

The same range-table test also declined, until #438, five near-direct
shapes that the count path does not serve: `count(*)` with a `FILTER`,
with `OFFSET`, inside an expression, under `DISTINCT` and under
`GROUP BY ()`. Each runs a scan, which the decline left to the estimate
without a walk: `pg_class`'s, else the 1,000-row default. Since #438 they
plan a statistics walk and are sized like any scan.

## Superseded · 2026-12-17

§2's per-statement formula, “S config GETs, S loadTable GETs”, and, in
module 06d, “two catalog requests per table per plan (configuration,
load-table)”: a walk that found no configuration in its statement's scope
asked the catalog for it. Since 2026-12-17 the walks of one planning cycle share one configuration
response, and a backend keeps a catalog's configuration across its
statements unless `lakehouse.catalog_config_ttl_sec` is zero (§4, "The catalog's
configuration across planning and statements"). The load-table request of
every walk is unchanged.

## Superseded · 2026-12-15

“Mutable metadata always uses one byte and compares it with the retained
first byte.” This remains the default. The optional wider check in §6 lets
operators measure tiny-response stalls without widening data probes or
weakening the first-access rule.

## Superseded · 2026-12-14

The original recorded S3 section was labelled **Rust only** and stated
“No SQL, Python or ProximaDB adapter opts in here.” The installed Glue
fixture and the ProximaDB adapter now cover opt-in use. This changes
host availability only. The publication trust requirements still apply.

## Superseded · 2026-12-13

The original R1 language applied to every new range. It remains binding
for the handle cache and current scoped implementation. The proposed
scoped exception permits a validated instance hit only after independent
object admission. This preserves the provider decision on every new open.

The earlier blanket exclusion of worker imports from retained ranges
left each new worker cold. The exclusion continues when admission
evidence is incomplete. A worker never inherits a leader grant.

## Superseded · 2026-12-12

§4 said that bound and scoped reads share per scan: under the statement scope
a bound scan opens one handle when it is prepared and reads every object from
the manifest list on through a clone of it; module 06b added that two bound
scans never share a handle. With a handle per scan, a statement that scanned
one bound table twice read its files twice; in the historical q35 receipt the
bound plan's logical range requests fell from 496 to 253 at SF10 (§9; module
06b). #302 lets a later admitted S3 scan in the same running statement clone
the handle an earlier scan opened, for the same table UUID, snapshot, approved
root and connection (§4, “Bound scans of one pinned table”). Each scan still
makes its own metadata admission, and a range not yet read through the handle
still reaches the provider (R1).

## Catalog isolation · 2026-12-13

[21a object and block identity](modules/21a-instance-ranges.md#object-and-block-identity--2026-12-13)
defines the retained namespace for both PostgreSQL policies and recorded
hosts. A shared budget does not merge catalog names. Each admission
validates the object before serving any range. Scope errors and recovery
to the owning pool. Keep storage-handle lifetime and statement reuse
unchanged.

## Published inventory experiment · 2026-12-14

[Validated inventory for published S3 reads](modules/23a-published-inventory.md)
separates manifest packing, per-object validation and the cost of rebuilding
the unpruned task inventory. Preserve the independent provider decision
under I1 and a new grant and meter for each recorded open.

## Parquet decode batches

The host selects a target for new scans. PostgreSQL snapshots
`lakehouse.decode_batch_rows` from the backend at open. Embedded callers pass
a validated `DecodeBatchRows::new(rows)` to `with_decode_batch_rows` on
`RunReadOptions` or `PublishedReadPlan`. The range is 1,024 (default) to
131,072 inclusive. The configured window limits, cache key rules, predicate
semantics and byte admission policies stay the same. Actual requests can
change. When the first row group is shorter than the effective target, the
reader declines continued-group windows to preserve the first pull. Adaptive
window growth also observes physical pulls. Record range counts, transferred
bytes and cache hits alongside elapsed time when comparing settings.

A local PostgreSQL 19 FDW control with caching disabled read a BIGINT and a
DOUBLE PRECISION column across three 65,536-row groups and a 31-row tail.
The same result took 17 ranges (3,921,176 bytes) at 1,024 rows and 48 ranges
(4,574,682 bytes) at 131,072. This example depends on the file layout.

Growth requires an Arrow primitive byte width for every physical column
in the projection. The reader uses an 8 MiB estimate per pull. Allow four bytes for positions plus at least eight bytes and a
validity byte per column per row. Keep the 1,024 floor. This estimate excludes
decoder scratch space and downstream allocations. A bit-packed Boolean,
variable-width field, nested field or missing column keeps the entire
projection at the default. Check expanded UTF-8 defaults before
allocation. File tails, specialized decoders, pruning and deletes may reduce
output further. Preserve absolute positions through skipped groups and deletes.
Larger pulls increase work between demand checks and can exhaust retained
byte budgets. Authorization, cancellation and release still apply per pull.

The FDW batch view shares the Arrow value buffers for Int64, Date64 and
Float64, and since 2027-01-01 for Int32, Float32, Date32, Time64 in
microseconds, FixedSizeBinary(16) and a Decimal128 with a value beyond 64
bits, through the lifetime of the view. Rust consumers of `BatchColumnView`
now see `ScalarBuffer` for these value arrays. The C view layout is unchanged.
Validity mapping and unsupported conversions still require work.
PostgreSQL consumes projected values as Datums in tuple slots. Embedded
visible batches keep their own compaction and admission accounting.

### One payload per column

Since 2027-01-01 a `BatchColumnView` holds the NULL bytes of a column and
one `ColumnData`. A variant of `ColumnData` is a kind of the C interface
together with the one buffer that kind reads: `Bool`, `Int64`, `Float64`,
`TimestampUs`, `Text`, `Bytes`, `Date32`, `Rendered` (the spans and the
text they lead into), `Decimal64` (the unscaled values and the scale),
`Int32`, `Float32`, `Date32Days`, `Decimal128` (as `Decimal64`, in 128
bits), `Time64Us` and `Bytes16`.
The view stores no kind, so a kind cannot disagree with its buffer.

Follow these rules when adding a kind:

- The kind is derived from the data. `ColumnData::for_c` gives the kind,
  the value pointer, the scale and the span pointer of a variant in one
  match, and `batch_parts_for_c` copies them into `PgDatalakeBatchColumn`.
  No other code selects a buffer by kind. A reader in Rust matches on the
  variant, or calls an accessor such as `i64s()`. Outside the tests each of
  these matches names every variant, so a new one does not compile until
  all of them handle it.
- One table maps an Arrow type to its variant: `column_data` in
  [`column_data.rs`](../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet/column_data.rs).
  `array_columns` only walks the projection, makes the NULL bytes and
  names the column in an error.
- The numbers of the kinds, 1 through 15, and the layouts of `BatchSpan`,
  `PgDatalakeBatchColumn` and `PgDatalakeRowBatch` are fixed. Rust asserts
  each number, size, alignment and field offset at compile time beside the
  structures in `ffi.rs`. `batch_fill.c` asserts the same numbers, sizes
  and offsets with `StaticAssertDecl`. A new kind takes a new number.
- The generated header names the kinds `PG_DATALAKE_BATCH_KIND_*`. C
  compares `kind` with those names, never with a number.
- The views of `batch_view_parity_tests` pin what every Arrow type hands
  to C. Change how a test reads a view when the view changes, never what
  it expects. A type that moves to a new kind changes the kind and the
  buffer that its rows expect, never a value or a text.

The change that introduced `ColumnData` left every batch as it was: the
kinds, values, NULL bytes, spans, scales, shared buffers, cell texts and
errors that reach C are the same, and the parity matrix passes with its
expectations untouched. The charge for the buffers of a column is the same
for every kind.

One number that PostgreSQL prints did change. The view itself shrank from
152 to 72 bytes on a 64-bit build, and a view is charged at its true size:

- A batch that waits in a helper queue with its converted columns counts 80
  bytes less for each projected column. For the same batches in the queue,
  `Lakehouse Helper Queue Peak Bytes` in `EXPLAIN (ANALYZE)` is lower by
  that much.
- The byte limit of that queue counts the same bytes, so it has that much
  more room before a helper waits.
- `column_budget::required`, which reserves a view under a memory budget,
  is lower by the same 80 bytes a column. PostgreSQL starts no helper under
  a budget today, so no scan shows it.

A test pins the 72 bytes and the charge of a column without rows, which is
its slot alone. A change of that size moves the line of `EXPLAIN` again:
state it in the same change.

#### 32-bit values as stored

An Arrow `Int32`, `Float32` or `Date32` column crosses to C as it is, in
the buffer of the array with its slice offset, as `Int64` does. Before, Rust
copied it into 64 bits and C narrowed it again. Three kinds name the 32-bit
buffers:

| Arrow type | Kind | C reads | PostgreSQL types read without text |
|---|---|---|---|
| `Int32` | `Int32` = 10 | `int32` | `integer`, `bigint`, `smallint` |
| `Float32` | `Float32` = 11 | `float` | `real`, `double precision` |
| `Date32` | `Date32Days` = 12 | `int32` days since 1970 | `date` |

Kinds 1 through 9 keep their numbers and meanings. `Int64` holds `Int64`
and `Date64`, and every integer, date and time of a staged batch. `Float64`
holds `Float64` and the floats of a staged batch. No Arrow type gives
`Date32` (7, days in 64 bits) any more. It keeps its number.

The values, errors and SQLSTATEs of a query are the same as before:

- `smallint` takes the values directly if every row of the batch fits,
  deleted and NULL rows included. If one does not, the whole batch goes
  through the text and the input function, which accepts or refuses each
  live value as before. The 64-bit kind has the same rule. Before, a batch
  with less than a quarter of its rows live had zeros in its other rows, so
  a deleted value out of range did not send it that way. Now it does, and
  the results are the same.
- `real` takes the bits of the file. Before, `float4in` read them back from
  the shortest text of the number in 64 bits. That text rounds to the same
  `float`, for subnormals, both zeros and both infinities too. Every NaN had
  become the one NaN of `float4in`, so C still returns that one. All 2^32
  patterns were compared. `double precision` takes the same conversion in C
  that Rust made, which keeps the sign and the payload of a NaN.
- A 64-bit float still reaches `real` through its text.
- A date keeps the range check and its message. Any other target type, a
  domain among them, goes through the text, which is unchanged.
- A dead or NULL row of a shared buffer holds what the decoder left there,
  not zero. Nothing may read such a row as a value.

`lakehouse_batch_is_integer` and `lakehouse_batch_integer` in `batch_fill.h`
read both integer kinds. `refresh_distinct` and the join counts use them, and
choose the width outside the loop over the rows.

With `lakehouse.join_count_capture` on (off by default), a scan now also
records its counts if a deleted value out of range sends a `smallint` or
`integer` column through the text. Before, it did not for such a column over
64-bit values, or for a `smallint` column over 32-bit values in a batch with
at least a quarter of its rows live.

Two numbers change, because these columns have no buffer of their own:

- A batch that waits in a helper queue with its converted columns counts 8
  bytes less for each row, deleted ones included, of each projected column of
  these types. `Lakehouse Helper Queue Peak Bytes` in `EXPLAIN (ANALYZE)` is
  lower by that much for the same batches, and the byte limit of the queue
  has that much more room.
- `column_budget::required` is lower by the same 8 bytes. PostgreSQL starts
  no helper under a memory budget today, so no scan shows it.

[`narrow-kinds-check.py`](../../src/test/lakehouse/fixtures/narrow-kinds-check.py)
reads the three types as every type above, on the fork and on stock
PostgreSQL 17, 18 and 19. `batch-pull-check.c` checks each pair of kind and
type, and `fdw-distinct-check.py` compares the statistics and join counts of
int keys with those of equal bigint ones.

#### Uuid, time and wide decimals as values

Before, these columns became text in Rust, one allocation for each value,
and the input function of the type read the text back. Three kinds carry the
value itself:

| Arrow type | Kind | C reads | PostgreSQL type read without text |
|---|---|---|---|
| `Decimal128` of a scale of zero or more, with a live value beyond 64 bits | `Decimal128` = 13 | `int128`, and `decimal_scale` | `numeric` |
| `Time64`, `Time32` | `Time64Us` = 14 | `int64` microseconds of the day | `time` |
| `FixedSizeBinary(16)` | `Bytes16` = 15 | 16 bytes, the first byte of a uuid first | `uuid` |

The structure of a column has no field for a width, so the width of 16 is in
the name of the kind. A `bytea` column is never of this kind: over a fixed
column of any width, 16 included, the reader gives it
[the stored bytes](05-types.md#2-precision-rules) as `Bytes`. Any other target
type over a width other than 16 is refused as before.
A time in microseconds, which is what a file holds, a uuid and a wide decimal
are read in the buffer of the array. The other time units are converted into
a buffer of the column.

The values, errors and SQLSTATEs of a query are the same as before:

- `time` takes the values directly if every row of the batch lies within 0
  and 24:00:00, deleted and NULL rows included. `AdjustTimeForTypmod`, which
  `time_in` calls too, rounds them to the precision of the column. If one
  row does not, the whole batch goes through the text, and `time_in` decides
  on each live value. It refuses most of them, and reads -1 microsecond as
  midnight because of how the text spells it. That is as before.
- `numeric` takes the values directly if it has no typmod, or the scale of
  the file and more than 18 digits. Any other scale goes through the text,
  where PostgreSQL rounds. A batch whose live values all fit 64 bits stays
  `Decimal64`. With more than 18 digits declared it no longer goes through
  the text either, because any 64-bit value fits them.
- A decimal value that fits 64 bits becomes a `numeric` through
  `int64_div_fast_to_numeric` in either kind. PostgreSQL exports no function
  for 128 bits. So C makes the digits of base 10000 of any other value and
  hands them to `numeric_recv` in the form that `numeric_send` writes. That
  function is public, checks its input, and applies the typmod by the same
  code and with the same error as `numeric_in`. The reader has no copy of
  PostgreSQL's private structure of a `numeric`.
- Any other target type gets the same text as before.

The text exports stay: `pg_datalake_rows_batch_cell_text`,
`pg_datalake_scan_helpers_batch_cell_text` and `pg_datalake_delta_cell_text`.
Each has callers, for other target types, a typmod that rounds, times outside
the day, decimals of a negative scale, text in a database that is not in
UTF-8, and the dates and times of a staged batch.

The conversion of one value was counted in instructions with callgrind, in a
program of its own that runs the functions of both ways on 8,192 values, on
stock PostgreSQL 19. Stock 17 and 18 differ by about one percent. This is not
the time of a query.

| Column | Through text | As a value |
|---|---|---|
| `uuid` | 9,429 | 153 |
| `time` | 5,111 | 57 |
| `time(3)` | 5,125 | 71 |
| `numeric`, scale 18, prices with 2 places | 2,875 | 1,157 |
| `numeric`, scale 18, 22 digits | 2,829 | 1,466 |
| `numeric`, scale 2, 1 value in 100 beyond 64 bits | 2,466 | 488 |
| `numeric`, scale 2, 20 digits | 2,753 | 1,432 |
| `numeric`, scale 10, 24 digits | 2,940 | 1,567 |
| `numeric`, scale 0, 38 digits | 3,221 | 1,829 |

Two halves of 64 bits, joined with the arithmetic of `numeric`, took 1,742
to 4,910 for the same columns, more than the text in three of six.

Two numbers of memory change:

- A waiting batch with converted columns has no text of these types any more.
  `Lakehouse Helper Queue Peak Bytes` in `EXPLAIN (ANALYZE)` is lower for the
  same batches, and the byte limit of the queue has more room.
- `column_budget::required` has a bound for a uuid and a time, which it did
  not know before. A helper or a view under a memory budget refused such a
  column. PostgreSQL starts no helper under a budget today, so no scan shows
  it. For a decimal the bound is 8 bytes a row in every case.

[`wide-kinds-check.py`](../../src/test/lakehouse/fixtures/wide-kinds-check.py)
reads the three types as every type above and compares the stored form of each
`numeric` with that of `numeric_in`, on the fork and on stock PostgreSQL 17,
18 and 19. `batch-pull-check.c` checks each pair of kind and type and the
digits for every scale.

## REST configuration lifetime (2026-12-20)

Use `lakehouse.catalog_config_ttl_sec` to control retention of configuration
responses (USERSET, 0 through 600 seconds, default 600). Set zero to disable retention.
Anvai Lake I/O resolves one duration in seconds. There is no second TTL.
Zero prevents retaining the configuration and any table answer derived
from it across statements. A server default, session SET and
transaction SET LOCAL follow PostgreSQL precedence. A changed lifetime
clears the backend's retained answers, including on rollback or RESET.
Statement sharing is still governed by
lakehouse.reuse_scope. Reusing a configuration alone never skips a table
lookup. A kept table answer also requires its own age and all the
[statement eligibility checks](#table-answers-across-statements--2026-12-22).

**2026-12-29.** Anvai Lake I/O shares one immutable configuration response
among eligible lookups through the same catalog, warehouse and token. The
backend, planning cycle, batched answers and statement can hold references
to the same response. A reference alone permits no future lookup. Existing
holders release the response when their own scopes end. A configuration
containing storage credentials in either map stays out of the backend
cache. Storage options remain separate for each client. Route selection
and storage binding look up the needed keys directly, preferring catalog
overrides to defaults and preserving explicit client storage options.
See [23a](modules/23a-published-inventory.md) for the separate
published inventory owner and the ten-second qualification policy.

### Catalog age migration (2026-12-30)

The PostgreSQL adapter accepts only the four
[reader ages](../../src/backend/access/lakehouse/READER-AGES.md) as active settings.
It no longer registers `lakehouse.catalog_config_ttl`.
At shared preload only, it reads an old startup placeholder as PostgreSQL
integer milliseconds and imports it as a dynamic default for the new name.
It rounds to the nearest second, with ties upward. Zero remains zero.
An invalid or out-of-range value supplies a zero fallback. An explicit
new value wins over the fallback. No configuration file is rewritten.
An old placeholder present at late module load instead gives a zero
fallback, so a temporary session value cannot become a lasting default.
See the [restart fixture](../../src/test/lakehouse/fixtures/catalog-config-age.py).

Replace old entries in files and startup arguments before a reload.
The import is a startup transition. Remove the old name even when the
new one is also present. Restart to discard the imported fallback.
Update role, database, connection and session settings separately
before upgrading. They are outside the preload conversion. After the
extension loads, the fork rejects a new SET of the old name. A stock
server can accept a custom placeholder without activating it. Check
`pg_settings` in the actual backend. A placeholder returned by
`current_setting` does not prove the extension is using it.

## Superseded · 2026-12-30 · REST configuration units

The original configuration lifetime was an integer number of milliseconds
in `lakehouse.catalog_config_ttl`. One duration in seconds replaces it
so operators can compare all four ages without unit conversions.
[Migration](#catalog-age-migration-2026-12-30) describes the startup
fallback and rounding. The previous ten-minute ceiling remains in force.


## Superseded · 2026-12-30 · Duplicate controls

The old `cache_catalog_config` switch and four `max_age` settings
are retired. Four explicit TTLs in seconds distinguish the object
being checked. The [migration table](../../src/backend/access/lakehouse/READER-AGES.md#upgrade-existing-server-defaults)
describes each mapping. The shared reader keeps one REST configuration
duration. An old off switch wins over either legacy duration during
startup migration. An explicit new TTL wins over that fallback. The
PostgreSQL metadata setting is limited to the effective 600-second ceiling.
The Python API and the shared preference wire are unchanged.
