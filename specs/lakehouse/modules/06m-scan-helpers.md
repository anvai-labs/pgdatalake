# Scan helpers: Rust decoder threads in one backend · 2026-12-22

**Read** [instance ranges](21a-instance-ranges.md),
[warehouse execution](06j-elastic-warehouse-execution.md) and
[scan controls](06l-scan-controls.md). This text was part of 21a until
2026-12-22. Its headings are unchanged.

## Status

One backend can decode several Parquet files at once on bounded Rust
threads. The question is whether that beats PostgreSQL's parallel workers
at the same CPU and memory, the first of
[06j's measurements](06j-elastic-warehouse-execution.md#measurements-that-settle-the-open-choices).
`lakehouse.scan_helpers` is 0 by default, so no scan uses helpers unless a
session asks. Asked, an ordinary managed scan and a foreign scan both do. The
stock extension has no helpers.

| Part | State |
|---|---|
| Pool, C interface, cancellation, teardown (S1 to S4a) | On `lakehouse-dev`, tested |
| Permits, file opens, rescan and join retirement in the backend (S4b to S4v) | On `lakehouse-dev`, tested with private fixtures |
| Credit for allocations under `lakehouse.memory_budget` (S4d to S4y and the slices after it) | On `lakehouse-dev`, tested. Budgeted scans still refuse helpers |
| Shared queue and unordered delivery (S2, revised 2026-12-22) | On `lakehouse-dev`, tested |
| [Managed scans](#managed-scans-on-helpers--2026-12-22) | Behind `lakehouse.scan_helpers`, off by default |
| [Foreign scans](#foreign-scans-on-helpers--2026-12-22) | Behind the same setting, in the fork only |
| [What the helpers did](#what-the-helpers-did--2026-12-22), in `EXPLAIN` | Counted for every helped scan |
| [Reads through the caches](#reading-through-the-caches--2026-12-22) | The caches of the scan's own process |
| Comparison at SF10 | Not started |

Three rules for the SQL integration, decided 2026-12-22:

1. Batches arrive in no file order. `LIMIT` without `ORDER BY` may return
   other rows than a serial scan, as it may under a parallel plan.
2. With `lakehouse.memory_budget` on, a scan starts no helper until its
   plan, decoder scratch, queued batches and retained results are all
   covered through final release. The decoder bound serves all readers and
   belongs to the [memory budget](21a-instance-ranges.md#memory-budget--2026-12-15).
3. A scan that cannot use helpers reads as it does today, and `EXPLAIN`
   says why. Helpers are refused to every scan of a statement planned for
   parallel mode, to a staged or capture-bound table, and to a table with
   rows, deletes or a truncate this transaction has not committed.

## Managed scans on helpers · 2026-12-22

A serial `LakehouseManagedScan` takes its batches from one
[source](../../../src/backend/access/lakehouse/batch_source.h). The source
asks an optional provider at the first demand of each pass. The
[helper provider](../../../src/backend/access/lakehouse/helper_source.c)
starts a pool, pulls its batches on the backend's thread and joins it on
every exit. When it declines, the backend opens the files itself. Visibility,
tombstones, TIDs and slots stay with the scan and do not know who decoded.

**What stays equal to a serial scan.** A scan read to its end returns the
same rows and types and skips the same files. It sends the same object
requests while the cache that keeps its ranges holds the scan. That is the
shared instance cache when it is on, and else the
[backend's private pool](#reading-through-the-caches--2026-12-22).
Only the order of rows differs. Each batch carries its file and position, so a
row keeps its TID. No SQL statement can read one from this scan node. The
[backend probe](#linux-backend-lifecycle-probe-s4q) compares them. A failed
open and a failed read keep their message, file and SQLSTATE. File-open
telemetry and join skips are charged to the call that was running.

**What a statement that stops early can notice.** Helpers read ahead, as
parallel workers do. A `LIMIT` or `EXISTS` can send requests a serial scan
would not. It can also fail on a damaged file that a serial scan would not
have reached.

**Join bounds can arrive late.** A hash join may fetch one probe row before
it builds the other side. The scan hands the bounds to the pool before its
next pull. Files not opened yet are skipped or pruned by them. A file already
open is read in full, as in a serial scan. Before a rescan, or before a
rebuilt side withdraws its bounds, the helpers are joined.

**Limits.** `max_parallel_workers_per_gather = 0` and
`lakehouse.scan_parallelism = 1` turn helpers off too. To compare a helper
scan with a serial plan, raise `parallel_setup_cost` instead. The queue holds
two batches and 8 MiB for each helper the scan could be granted, and one batch
of any size. While files open, the backend takes finished batches out of it and
may hold as many bytes once more.

`EXPLAIN ANALYZE` prints `Lakehouse Helpers Requested` and `Lakehouse Helpers
Started` once the setting is above 0. `Lakehouse Helpers Declined` gives the
reason of the latest pass:

| Reason | Meaning |
|---|---|
| `parallel plan` | The statement was planned with PostgreSQL workers |
| `parallelism limit` | One of the two settings above, or fewer than three CPUs |
| `capture-bound table`, `staged table` | The scan adds rows that are not in the files |
| `uncommitted changes` | This transaction inserted, deleted or truncated here |
| `memory budget` | `lakehouse.memory_budget` is on |
| `bound read` | The read has a storage root of its own |
| `no planned files` | Pruning left nothing to read |
| `no free helper` | The backend's or the server's permits are taken |
| `start failed` | No thread could start, or an open portal uses another request limit |

A `SELECT` of every column without a filter is not a `LakehouseManagedScan`.
It has neither parallel workers nor helpers.

The [parity fixture](../../../src/test/lakehouse/fixtures/scan-helper-parity-check.py)
checks helper starts on analyzed plans. It covers every
column type, the text fallback, position deletes, pushed predicates, rescans,
`LIMIT`, suspended and closed cursors, cancellation, an aborted transaction,
`COPY TO PROGRAM`, joins, a pass that begins again without its bounds, a
missing and a damaged file, telemetry and the server's permit limit. It checks
every reason above except `capture-bound table` and `bound read`.
The [parallel fixture](../../../src/test/lakehouse/fixtures/managed-parallel-check.py)
holds a cursor open over uncommitted updates, across rescans and savepoint
rollbacks. Helpers decline until the last update is rolled back, then start.

**2026-12-31 · Cancellation observations.** In one backend warm
the scan with helpers off and record its Linux task IDs. Restore
the helper request before the first timeout. For both 300 ms
timeouts require SQLSTATE `57014`, reset the timeout and compare
task IDs immediately with the idle set, twice on the first pass.
Report added and missing IDs, names and blocked signal masks where
available, even when counts agree. Fail on the first mismatch.
A task can disappear while its status is being read. Keep its ID
in the comparison. After each pass require the full expected grant
in a new analyzed scan. These checks measure recovery. They cannot
identify a changed task as a helper or establish that a helper was
running at the instant of cancellation.

## Foreign scans on helpers · 2026-12-22

A serial foreign scan reads through the same source and asks the same
provider. What the section above says about results, errors, late bounds,
limits and `EXPLAIN` holds here too. These points differ:

* Its reasons to decline are the shared ones. A foreign table has no staged
  or uncommitted rows of its own.
* An upper COUNT that must read rows opens its own session and stays in the
  backend.
* `EXPLAIN` and telemetry read the source's totals: files, their manifest
  bytes, row groups and a pass that began again. The helpers report into the
  same totals. For a scan that reads to its end the numbers equal a
  serial scan's. One that stops early can count more, because its helpers had
  opened files ahead.
* The stock extension compiles the source without the provider. The setting
  does not exist there.

In a parallel plan each participant claims tasks from the shared counter. It
never begins again without its bounds, because the counter has no task left
to give it. The join filter asks for a second pass only of a serial probe,
and the source refuses one to a participant as well.

The [parity fixture](../../../src/test/lakehouse/fixtures/scan-helper-parity-check.py)
runs its cases over a managed and a foreign table of the same files.

## What the helpers did · 2026-12-22

A comparison with parallel workers needs more than a run time. It must show
that the helpers ran, whether they shared the work, and what waited. The pool
counts this for every scan. `EXPLAIN (ANALYZE)` prints it once a helper has
started, summed over the scan's passes:

| Line | Meaning |
|---|---|
| `Lakehouse Helper Batches` | Batches each helper put into the queue, idle helpers included. Uneven counts show skew |
| `Lakehouse Helper Queue Peak Batches`, `Peak Bytes` | The most that waited in the queue, each at its own moment. A batch a helper holds, or the backend reads, is outside it |
| `Lakehouse Helper Queue Full Time` | Helpers waiting for room, summed over them. High: the backend is the slower side |
| `Lakehouse Helper Batch Wait Time` | The backend waiting for a batch. High: decoding or storage is the slower side |
| `Lakehouse Helper Open Wait Time` | The backend waiting for file-open permits and for the files to open |
| `Lakehouse Helper Stop Time` | The backend waiting for the helpers to end, at the end of the files or before it |

* `TIMING OFF` leaves out the times and keeps the counts. With
  `auto_explain.log_analyze` on and `auto_explain.log_timing` off, a timed run
  leaves its own evidence without a clock call per row.
* Under a `LIMIT` the scan is still open when the plan is printed. Its counts
  and times are then those of the moment, and its stop time is missing.
* A helper blocked behind a full queue counts up to the moment of reading,
  also when the scan ends early and it never sends.
* `Batches` is a list. JSON, XML and YAML print its members as strings, as
  PostgreSQL does for every list.
* The queue holds up to two batches and 8 MiB for each helper the scan can
  get. One batch of any size passes an empty queue. What the backend takes
  out while files open is not in the queue and not in its peaks.
* The counters never steer a scan. They say nothing about memory outside the
  queue, or about how long a cancel takes to arrive.

The [queue test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/scan_helpers/pool/tests.rs)
scripts who waits and checks each number. The
[parity fixture](../../../src/test/lakehouse/fixtures/scan-helper-parity-check.py)
checks the lines over whole, repeated and early-ending passes.

## Reading through the caches · 2026-12-22

A helper reads through the caches of the backend that lent it the read, and
keeps none of its own:

* **The backend's private ranges.** Preparation captures the backend's pool,
  and each helper binds its files there. The backend keeps one budget however
  many helpers run, and its next scan finds what they kept.
* **The shared instance cache.** Helpers look up and publish ranges under the
  scan's own catalog identity, with the statement's storage authority.
* **The session's switch.** The client holds the backend's switch itself, not a
  copy. A scan that is paused, or that helpers are reading, observes every
  later change of `lakehouse.instance_cache` and the cache sizes.
* **No part in the memory ledger.** A helper still sends no registration,
  reservation or release. With `lakehouse.memory_budget` on it reaches the
  owner not at all, and no scan starts one.

A parallel worker differs in one point: it shares ranges only through the
instance cache. With that cache off it retains none.

**A cache smaller than the scan.** Helpers can then send somewhat more
requests than a serial scan, and the number varies from run to run. In a
private pool, files in progress at once evict each other's ranges, and a
range that arrives while another is written to the disk tier is not kept. A
small shared cache shows the same effect. In the review of this change a
serial scan of 12 files sent 317 requests. Four helpers sent 329 to 340
through a 4 MB private pool without a disk tier, and 331 to 345 through a
4 MB shared cache. With a shared cache that held the table, the counts were
equal. Compare arms with a cache that holds the scan.

The [parity fixture](../../../src/test/lakehouse/fixtures/scan-helper-parity-check.py)
compares the origin's requests with a serial scan's: repeated in one session,
and against a cold and a warm shared cache. It also reads through a pool
smaller than the table, where only the rows must be equal. The
[owner test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance_tests.rs)
turns the switch off and on around helpers that hold an older client.

## Experiment · backend threads and PostgreSQL workers · 2026-12-13

**Proposed measurement only.** Test whether one backend can share more than
cached ranges while narrowing the work returned to the SQL executor. The
current PG owner shares eligible bytes across sessions. Threads share a
process heap only for that process's lifetime. These are independent decisions.

The [DuckDB scheduler](https://github.com/duckdb/duckdb/blob/main/src/parallel/task_scheduler.cpp)
runs CPU work on threads. The [pg_duckdb planner](https://github.com/duckdb/pg_duckdb/blob/main/src/pgduckdb_planner.cpp)
wraps eligible plans in a CustomScan and clears parallel mode on its
standalone planned statement path. Record actual plans and threads for each
tested build. A Python DuckDB timing includes a different frontend. It
cannot establish the gain from changing PostgreSQL scheduling.

    PostgreSQL backend main thread
      authorize, pin, plan, reserve CPU and bytes, poll interrupts
             |
             +-- ordinary plan --> Gather --> PostgreSQL participants
             |                              one reader CPU lane each
             |
             +-- experimental node without Gather
                    +--> bounded Rust tile workers in this backend
                    |       shared immutable plan, file metadata, buffers
                    |       local decode scratch and partial states
                    +<-- bounded Arrow batches or mergeable states
             |
      PostgreSQL checks residuals, finalizes SQL and delivers results

### Factor the comparison

Start with identical pinned published data, projection, predicates, deletes,
batch size, validation and total memory, scratch and request limits. Keep
the SQL plan above the scan equivalent for the first comparison. Then
allow PostgreSQL to choose the best complete plan, including parallel hash
joins and aggregation. Report both results.

| Arm | CPU placement | Question |
|---|---|---|
| Serial | One backend, no CPU helpers | What does one ordinary scan cost? |
| Process | Current leader plus actual launched PG workers | What do separate heaps, Gather and parallel SQL cost or save? |
| Thread | One backend, bounded helpers, ordinary slot output | What changes from sharing the plan, compatible storage client, immutable metadata, footer work, range coordination and memory budget alone? |
| Vector | Serial and threaded scan with proven Arrow filters and projection, then separately partial count | Which additional work is avoided before slot conversion? |
| Hybrid, later | Split one fixed budget across processes and helpers | Does a mixed allocation beat both pure arms on skew or heavy decode? |

Keep existing FDW projection, eligible row filtering and PostgreSQL
residual checks in the baseline. Record rows decoded, rows surviving each
filter, SQL slots emitted and partial states returned. Separate identical
pushdown from incremental vector work. Use `COUNT(nullable_column)` on mixed
NULL and non-NULL values and prove the data is read. A simple `COUNT(*)` on
a delete-free pin can use manifests alone and has no parallel scan twin.
Keep that as a separate metadata control.

Run each eligible arm with reuse off, the same instance owner cold and warm,
and a warmed process-local handle where available. Include separate sessions
and process churn. Do not replace shared retention with a private cache in
only one timing arm. Match Python DuckDB with embedded Python, and compare
pg_duckdb with the stock FDW through identical PostgreSQL clients where
the same snapshot and semantics are supported. Report unsupported cells.

### Safety and admission gates

* Today `lakehouse.scan_parallelism` caps each enclosing lakehouse Gather
  separately. It leaves unrelated Gathers alone. The default of 4 includes
  the leader. Zero uses available CPUs less one with a floor of one.
  On four visible CPUs this allows one leader and at most two additional
  participants for that Gather. A value of 1 serializes that scan.
  For the whole-statement serial control set
  `max_parallel_workers_per_gather = 0` before planning, disable CPU
  helpers and verify the actual plan and launches. Preserve both serial
  overrides. Select the experimental single-backend threaded plan through
  the host planner without relying on either serial override.
* Admission counts decoders. A backend that only drains results is none.
  *(Superseded 2026-12-23: the proposal charged the main backend even then.)*
  Count workers across all Gathers and helpers against a single
  query budget and a host-wide limit across concurrent queries. Refuse
  additional helpers when global admission is unavailable. Record CPUs
  available, affinity, quotas, planned and observed concurrent participants.
  Initially allow no extra CPU helpers under Gather. The current
  `lakehouse.range_prefetch_concurrency` default of 4 controls I/O per open
  file. Count outstanding requests separately and cap them across the query.
* The backend main thread alone touches PostgreSQL APIs, memory contexts,
  signals, RLS, transactions, interrupts and errors. Before enabling threads
  prove safe signal inheritance, fork boundaries and teardown on supported
  builds. Helpers operate on owned Rust inputs and return typed failures.
  Reserve a drain path. On cancellation, error, LIMIT, rescan or grant loss,
  stop dispatch, unblock queues, retire the old generation and join helpers
  before freeing state or raising an SQL error. Never unwind across the ABI.
* Start with whole-file tiles from [02d](02d-embedded-published-reader.md).
  Preserve absolute delete positions and exact-once coverage. Keep mutable
  decoders private. Share only within the authorized plan lifetime and charge
  retained buffers to their last reference. Do not share a credential,
  cursor or cache lease between grants. Preserve demand-first reads and
  per-pull revocation checks. Recorded replay and managed overlays require
  their own proofs before enabling threaded execution.
* Pruning evidence still requires exact residuals. Only reduce rows after all
  applicable deletes, security checks and exact filters. Begin with count
  under proven semantics. Test empty inputs, NULL, errors, overflow, ordering,
  early stop and cancellation with full queues. Leave unsupported operations
  in PostgreSQL. No restart that duplicates previously delivered rows.

### Prerequisite proofs for the helper arm · 2026-12-20

This section and the S1 to S4 sections below record each slice as it landed,
most of them before any SQL scan could start a helper. What a scan does now is
in [Managed scans on helpers](#managed-scans-on-helpers--2026-12-22) and
[Foreign scans on helpers](#foreign-scans-on-helpers--2026-12-22), which win
where an older sentence differs. With `lakehouse.memory_budget` on no
scan starts a helper, so the funding rules below still wait for a caller.

The [reader tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/scan_helpers.rs)
and [owner socket test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance_tests.rs)
exercise Rust threads only. They start no PostgreSQL scan.

* **R1.** Two loopback GETs share the existing current-thread Tokio runtime.
  The second finishes while the first response is withheld. A separate
  read returns `ReadInterrupted` on token cancellation with its response
  still withheld. Use this runtime for the first helper experiment.
* **R2.** A new thread starts without an enabled budget. With the owner
  address and budget flag set, two live 4 MiB execution permits in one
  process fill an 8 MiB budget. Another byte is refused. Dropping and
  flushing the permits separately returns usage to 4 MiB and then zero.
  A cross-thread drop queues release for the acquiring backend.
* **R3.** Clones of one storage handle can issue overlapping GETs. A clone
  can finish after the original handle drops. This covers the transport.
  Cache admission and reuse on a helper still need their own checks.
* **R4.** Compile-time checks cover moving the handle, scan and prepared
  plans, Parquet cursor and delete state between threads and sharing
  references to both plans. A movable plan can still contain a host probe.

S4d covers settlement across worker exit for funded allocations.
Before enabling helpers, account for all retained memory and provide the
authorized cache context. The safety and admission gates above still apply.

### One file on a Rust helper (S1)

The [unit runner](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/scan_helpers/unit.rs)
needs host integration. A caller supplies one
file index in an admitted, scoped plan. The runner owns the projection and
join predicate, opens a private cursor on the existing runtime and calls
the SQL reader's batch path. Only the projected Arrow arrays, file index,
absolute batch start and live row indices cross the thread boundary.
Only live indices identify results. A row's file position is the batch
start plus that index. Private delete columns and borrowed spans stay on
the helper. The receiving thread builds its own SQL views from them.

Admission replaces the root's host probe before any helper open and
removes the task probe. The same Rust token covers the root, storage I/O
and the checks around each pull. An
ordinary managed or foreign scan has no such
root: each file open attaches the token. It qualifies through its own read
authority. A read with a root qualifies only through direct managed
preparation, which only tests request. Recorded replay is identified at
snapshot selection, including when the caller uses no cache. Generic
preparation, owned streams and imported worker plans never inherit
eligibility. The runner also declines existing cancellation tokens,
recorded caches, and hosts with an enabled memory budget. Keep these
paths serial until their admission and lifetime requirements are met. A static cache grant refuses a read with a root. An
ordinary read keeps its grant and lends it to its helpers.

The [signed fixture tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_task_tests/scan_helpers.rs)
compare the serial cursor's live positions and values, including nulls,
duplicates, filters and deletes. Binary buffers survive cursor drop and
thread exit across three batches. Cancellation stops a held GET before the
origin replies. A sink can stop delivery, a denied read returns a task
error and an unwinding panic returns a distinct failure. These checks do
not cover pool scheduling, blocking queues, host admission or SQL execution.

### Rust helper pool (S2)

The [pool](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/scan_helpers/pool.rs)
starts on first demand with one admitted S1 plan, a fresh cancellation
token and positive limits on workers, queued batches and queued payload
bytes. No file opens until all threads have started. An empty inventory
starts no threads. Partial startup cancels and joins the threads that did
start.

**Batches arrive in no file order.** All workers feed one queue. An idle
worker takes the next file the caller has authorized, whether or not the
files before it are finished. The batches of one file keep their order.
Each batch names its file and its first position, so a row's synthetic TID
does not depend on when it arrives. An ordinary scan promises no order,
and PostgreSQL's own parallel scans keep none.

The width is the minimum of the file count and all three limits. The queue
limits cover the scan as a whole. A worker that finds the queue full waits,
and waiting workers send in the order they arrived, so a wide batch keeps
its turn against later narrow ones. The byte limit bounds what waits beside
other batches: without a budget a batch of any width passes an empty queue,
because a serial scan would hold it too. A funded scan still refuses a
batch wider than the queue. Completion and failure take no queue space.

The backend has no other work while it waits for files to open, so it
collects finished batches meanwhile, oldest first, and returns them before
anything newer. Otherwise a full queue would stop the workers whose files are
open. What it holds stays within the queue's byte limit, counted once more
across all opens, and within 64 times the queue's batch limit. A batch that
does not fit stays in the queue. Stopping the pool drops what was collected.
*(Superseded 2026-12-23: the backend only waited while files opened.)*

Without the host budget, charge the capacity of the live index vector
and the Arrow buffers, including validity buffers and child arrays. Charge
the converted columns that travel with the batch too, for each buffer they
own: flags, widened values, spans and rendered text. A buffer that they share
with the Arrow arrays counts once.
A slice with no nulls can still retain the original bitmap. Read it
from the live array. Repeated projections of one array share one charge.
For flat columns count each
backing pointer and capacity pair once per batch, using at least the end
offset of the slice. For nested columns use Arrow's recursive live buffer
size, which can count shared child buffers more than once. Check the
sum for overflow. This bounds queued payload as reported by Arrow. It excludes
allocator overhead, hidden allocations of external owners, decoder
scratch, a producer's pending batch and results already transferred to
the caller. The separate host budget must cover retained memory through
the last reference before backend use.

An error cancels the scan and wakes producers and the consumer. Waiters
also check for external token cancellation at least once per timed wait
(10 ms, excluding scheduling). Stop and drop cancel, wake, join outside
the queue lock and discard queued results. The consumer joins before
reporting failure or EOF. A terminal failure is returned once. Further
pulls return EOF and repeated stops are harmless.

The [queue tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/scan_helpers/pool/tests.rs)
hold one file while the others are delivered, make a wide batch wait behind
narrow ones, fill each bound separately, recycle
capacity, and exercise cancellation, failed startup, worker errors and
panic during execution or teardown. Signed reads also exercise early
stop and cancellation with a GET outstanding. These are Rust tests.
The later slices cover SQL interrupt polling, backend signals, resource
admission and the foreign function interface.

### Scan helper C interface (S3)

The [host ABI](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/ffi/scan_helpers.rs)
exports the helper operations. A Rust test sets the direct admission flag.
An ordinary [managed](#managed-scans-on-helpers--2026-12-22) or
[foreign](#foreign-scans-on-helpers--2026-12-22) scan is admitted without it,
by its own unscoped read authority. Neither replay
nor a worker import inherits the flag.

* `pg_datalake_scan_helpers_begin` takes a live session, projection names
  as a JSON array (null pointer for no columns), positive worker, batch
  and byte limits, and an optional interrupt probe. Zero means refusal
  or error. A nonzero ID belongs to the calling thread and is never reused
  in the process. The caller keeps its session. Each pool has its own
  root and shares the admitted file inventory and delete membership
  with the caller (S4j). Admission replaces the root probe on the pool's
  copy. The probe passed to begin must stay callable
  through stop and must never raise an error or unwind.
* `pg_datalake_scan_helpers_next_batch` returns 0 for a nonempty result,
  1 for EOF and 2 for an error. S4c adds a negative return for an open
  request. Only a batch supplies a file index and a `PgDatalakeRowBatch`.
  The caller thread polls its probe outside the
  queue lock, including between timed waits. It retains the Arrow data
  and builds the same column views as the serial cursor. Pointers expire
  on the next pull, stop or terminal failure. A terminal read or conversion
  error joins the pool and persists through subsequent pulls. Invalid handles and
  null output arguments report an error without advancing any cursor.
* `pg_datalake_scan_helpers_batch_cell_text` uses the serial batch
  renderer on the owning thread. Pass the projected column ordinal and
  a physical row index from `live_idx`. Check the null flag first.
  The returned C string belongs to the handle until its next text request,
  pull, stop or terminal failure. A missing batch, invalid column, dead or
  out-of-range row or SQL null returns a null pointer and a diagnostic
  without advancing or invalidating the batch. Terminal errors persist.
  Funded scans refuse text requests until temporary rendering storage is
  bounded and charged. PostgreSQL type input functions stay on the backend.
* `pg_datalake_scan_helpers_stop` removes the handle and joins any
  remaining threads. It returns 0 on removal, 1 for an absent handle
  (including a repeated stop or a different thread) and 2 on error.
  Always stop a successful begin, including after EOF or error.

The [interface tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/ffi/scan_helpers_tests.rs)
cover a probe interrupting a held GET, stream errors, ownership after
session drop, file positions, nulls, duplicates, empty projections,
binary spans, timestamp and decimal conversion, stale handles and
repeated stops. These entry points alone do not provide a backend exit hook
or file-open permits. S4b and S4c add them.

### Unix thread startup and exit cleanup (S4a)

On Unix the [pool](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/scan_helpers/pool.rs)
blocks signals on the creating thread around each spawn. A worker
inherits that mask before it runs any Rust code. The mask uses
`sigfillset` and `pthread_sigmask`, subject to the platform's unmaskable
and thread-library signals. Restore the creator's saved mask after
each spawn, including a failed spawn or unwind. A mask setup or
restoration error fails startup. The pool records each new thread
before restoration so even a restoration failure takes the partial
startup cancellation and join path. No file opens during startup.

The host ABI adds `pg_datalake_scan_helpers_stop_all` for use by the
backend main thread outside any other scan helper call. Cancel and
wake all pools in that thread's registry before joining them. On
success all its handles and borrowed batches are invalid. Repeating
the call on an empty registry succeeds. A busy or unavailable registry
or a caught panic returns false. This function leaves other threads'
registries alone. Continue using the single-handle stop for normal
scan cleanup.

The [startup tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/scan_helpers/pool/tests.rs)
inspect selected signals before creation and in each worker, then
check the creator's mixed mask on success, failure and unwind.
[Exit tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/ffi/scan_helpers_tests.rs)
use two simultaneous scans, one with an outstanding GET. They check
that both pools are gone before the origin responds. The backend sections
below cover PostgreSQL signal delivery, fork boundaries and the exit callback.

### PostgreSQL helper admission (S4b)

The fork registers two settings. An
[ordinary managed scan](#managed-scans-on-helpers--2026-12-22), a [foreign scan](#foreign-scans-on-helpers--2026-12-22) and the backend
fixtures request permits.

| Setting | Scope | Default | Range |
|---|---|---|---|
| `lakehouse.scan_helpers` | User, requested helpers per scan | 0 | 0 to 1024 |
| `lakehouse.scan_helper_server_limit` | Postmaster when preloaded, otherwise internal | Twice the available CPUs at module load, capped at 2147483646 | 1 to 2147483647 |

[Process workers and helpers](../../../src/backend/access/lakehouse/read_planning.c)
share the participant calculation. Reserve one CPU for the OS with
a floor of one participant. Apply a positive `lakehouse.scan_parallelism`
cap to who decodes: the leader and its workers, or the helpers alone. A
backend that reads through helpers only collects their batches, so the
default of 4 allows a leader with three workers or four helpers. Both
serial overrides still apply. *(Superseded 2026-12-23: the cap counted the
backend itself, so a scan started one helper fewer than the cap.)*
Positive PostgreSQL worker caps limit process workers. A parallel
plan, a parallel worker or a backend in parallel mode gets no helpers.
The caller must identify a parallel plan even if no worker launched.

[Admission](../../../src/backend/access/lakehouse/scan_helper_admission.c)
counts all outstanding helper grants in a backend together, including
other portals and nested statements. At acquisition take the minimum
of the request, file count, remaining participant budget and free
helper permits in the instance. A named DSM segment holds the limit
from first attachment across databases. Do not wait for permits.
Zero means continue serially. Changing a session setting affects new
requests and leaves existing grants in place.

Each zero-initialized grant belongs to a scan memory context. Store
the pool handle immediately after a successful begin. Release on
refusal, rescan or scan end. Stop and join before returning permits.
A failed stop leaves the grant charged for retry. A reset callback
covers an abandoned scan. Before DSM detach the backend exit callback
drains remaining pools before returning outstanding permits. If the
final drain cannot confirm shutdown, log the failure and keep those
permits unavailable until restart.

The [two-session fixture](../../../src/test/lakehouse/fixtures/scan-helper-admission.py)
loads the production admission and planning code with a [test module](../../../src/test/lakehouse/fixtures/scan-helper-admission.c)
that supplies the CPU count and simulates Rust pool stops. It covers
a launched Gather, overlapping cursors, a statement timeout, stop
failure and retry, and termination while the final join is held.
This tests PostgreSQL permit ownership.

### File opens and outstanding helper requests (S4c)

The [backend pull loop](../../../src/backend/access/lakehouse/reader_admission.c)
is available to the fork. Both scans and the fixtures use it. The
backend owns the CPU grant for the scan. It acquires file-open permits
only when the pool asks and releases them before returning a batch.

* A negative pull result `-N` leaves both outputs invalid. The owner
  requests at most N permits, and at most one per granted helper.
  `lakehouse.file_open_concurrency` widens a single reader and does not
  limit helpers. The same DSM counter, waiter precedence and interruptible
  wait serve synchronous and helper opens. Pass the actual grant to
  `pg_datalake_scan_helpers_open`. It accepts one through N exactly
  once per request. A partial grant leaves the other files for a further
  request, during this wait or after it. Invalid grants return 2 without authorizing work.
  Repeating a pull before a grant repeats the request.
* Until a nonempty batch has been delivered, one worker reads one file.
  Empty or filtered files do not enable speculation. After visible output,
  request one file for each idle worker, and at most 32 files at a time. The caller
  waits while files open, so ask only when the queue is empty or at least
  half the workers are idle. Files excluded by the join bounds are never
  requested.
* A worker can finish its file while a slower one still opens. During that
  wait the pool asks the backend, through the callback `add_file_opens`,
  whether idle workers may open further files. The permits of finished opens
  serve first, then free ones, so a scan never holds more permits than it has
  helpers. The backend allows none while another backend waits for one, so it
  never overtakes a waiting backend. It answers at once and raises no error.
  All permits of the wave return together when its last open ends.
  *(Superseded 2026-12-23: an idle worker waited until every file of the wave
  was open.)*
* Collecting keeps the queue from filling, so the pool also counts the files
  whose batches wait for the backend. With two of them for each helper it
  opens no further file, and it asks again when fewer than one for each helper
  is left. A file whose rows are all filtered never counts, so two more rules
  hold: a batch that waits goes out before the next request, and while one
  waits an open wave stops growing once it added a file for each helper. A short `LIMIT`
  therefore stops after a few files, as soon as its rows were found.
* Each worker reports completion after opening its private cursor and
  before publishing batches. The owner waits for all granted opens and
  collects finished batches meanwhile, polling its interrupt probe. A full result
  queue cannot delay that worker's open acknowledgement. Success returns
  0. A failed or cancelled open stops and joins the pool before returning
  2. Release the permits in the backend's cleanup block on either path.
  On success retry the pull. No file-open permits cover a paused portal.

The [storage layer](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/storage.rs)
also caps concurrent helper I/O independently of CPU and file admission.
Pools begun through the host ABI on one backend thread share the captured
`lakehouse.range_prefetch_concurrency` limit. A different limit is refused
while any pool retains the old one. Each helper HEAD, whole GET, range
GET or conditional validation takes one permit through body consumption.
The bound applies to client futures. Cancellation can drop a queued or
active request before the origin replies. Ordinary readers retain their
existing policy.

The signed tests exercise partial grants, filtered files and a held
open. The backend fixture uses simulated Rust calls with the real
admission code to test suspension, errors and cancellation while a
synchronous reader waits. The backend and
[parity](../../../src/test/lakehouse/fixtures/scan-helper-parity-check.py)
fixtures run live pools through signals, a fork, pruning and managed rows.

**2026-12-29 · Cancellation after a partial grant.** In a Rust
pool with four helpers, take the first batch and grant only one
of the three remaining opens. Refuse both extra opens. Hold the
second file's range GET and interrupt from the caller. Check the
charged bytes against the requested interval. Before the reply,
require cancellation, no outstanding range charge, no requests
for the two pending files and no pruning observation. A stale grant
must fail and later pulls must return no rows.

A new pool using the same range limit must read all four files.
The first batch from the canceled pool must keep its live positions
and values through teardown. These are Rust checks without the
PostgreSQL memory budget or the backend permit allocator.

**2026-12-31 · F6 range refund.** Use
`reader-f6-refund-v1.json` with four workers and one range slot.
After delivering the first batch, grant one of three pending
opens and cancel with a request held on the second file. Before
the response, reacquire the entire 1 MiB immediately. While that
reservation is live even a zero-byte request must wait for a
slot. Drop the reservation. Retry all files on the same owner,
check live row counts by file and verify both scores of 20 in
the original output after dropping the cancelled pool. This
checks a Rust fixture with no real budgeted helper startup.

**2026-12-31 · F6 retained score validity.** At both positions in
`first_live_idx`, require a valid score matching `first_scores`.
Hold the physical values fixed and move a null from the deleted
row to each surviving row in turn. Only the deleted-row null may
pass. This control checks the retained batch after cancellation.

**2026-12-31 · Denial after a partial grant.** In
`reader-f6-failed-open-v1.json` repeat the refund setup but deny
the range on `later.parquet`. Require exactly one range GET there.
Report `ReadDenied` on file 1 with `opened` false. Check for no
later opens or pruning result. Refuse a stale grant and end the
stream. Reacquire the whole slot and byte allowance immediately.
With a responding fixture and the same owner, read all four files
again and verify the original live scores through teardown.

**2026-12-31 · First authorized open after pruning.** Give
file 0 bounds of 10 through 12 for field 17 and offer equality
to 21. Before delivery expect one pending open. Reject grants
of zero and two without consuming it or starting data I/O.
Require one skipped and zero opened files. Grant one and deny
the range on file 1. Reuse the failed-open checks for physical
file 1 with `opened` false and immediate full range recovery.
No worker may deliver a batch. Retry all four files on the same
owner without the hint or denial.

### Memory credit across helper lifetimes (S4d)

The [ledger client](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance.rs)
keeps one release queue and one reservation record per backend. The
backend alone registers, discovers or refreshes the owner address, sends
reservations and settles receipts. A missing owner with an enabled budget
refuses credit. S4h below replaces the earlier worker address snapshot.

* Serialize new reservations, recovery and receipt delivery within this
  backend. Record the key, class and byte count before sending. If the
  backend loses a reply, the next caller must resolve the same request
  before assigning a new key. Release a recovered grant that no
  allocation used. If that release fails, queue it without re-entering
  recovery, even at the normal batch threshold.
* A [funded buffer](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/front.rs)
  retains the backend's queue through its final slice. A destructor can
  append a receipt without waiting for socket I/O. Keep unacknowledged
  receipts visible during delivery. Only remove the completed prefix.
  An unanswered reservation alone also signals pending work at statement
  end so that the backend can arrange a successor owner.

The [Linux socket tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance_tests.rs)
run scripted pool tasks with the real owner and ledger. They drop slices
after both pools exit, replace the owner, lose a grant reply and a release,
and check that a competing pool can recover the credit. These tests cover
allocations that already use the budget interface. Keep budgeted read plans ineligible
until the plan, decoder scratch, queued batches and retained results
are all covered through final release.

### Helper output credit through the last consumer (S4e)

A [budgeted transfer](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/scan_helpers/output.rs)
funds the batch with one shared grant. S4s below credits an existing
index reservation toward the total. This is exercised with
scripted tasks and the Linux owner. Budgeted plans remain ineligible
for the real reader.

* Before copying or waiting for queue space, check the queue byte limit
  and acquire credit outside the queue lock. Include the full capacity
  of the existing live-index vector and the lengths of the flat buffers
  to copy, including offsets, value storage and any copied validity map.
  Use checked arithmetic. If either limit is too low, fail the scan
  before publishing that batch.
* Make aligned copies of these buffers so the output cannot retain an
  external allocation whose size Arrow cannot report. Repeated projections
  of the same array share one copy. Distinct arrays can require separate
  copies even when their input buffers overlap. Preserve slice offsets
  and row counts. Reject nested or child-bearing arrays on this path.
  With the budget off the original queue accounting and shared arrays
  still apply.
* Attach the same debit to each copied buffer and the live indices.
  A producer blocked on a full queue already owns credit. Dequeuing
  returns queue space. Execution credit lasts through the last independent
  buffer or slice, including after stop or join. A zero-column result
  carries its debit through the indices alone. The ABI retains the output
  behind borrowed pointers until the next pull or stop. A failed conversion
  invalidates it before reporting the error.

The [output tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/helper_output_tests.rs)
exercise these lifetimes and the one-byte-short limits. This covers the
transferred payload only. S4i below accounts separately for the caller's
column views. Measure the extra copy before drawing performance conclusions.

### Sharing retained Arrow storage with the Reader (S4f)

The [shared Reader code](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/retained_batch/payload.rs)
plans the projected arrays and invokes a reservation function once,
before building the retained buffers. Each distinct projected array
appears once in the plan. Reconstruct column order and repeated fields
after attaching the same reservation to each data and validity buffer.
The caller chooses which budget can grant the bytes. Keep owner discovery,
registration, queue limits and the PostgreSQL ledger outside this operation.

* [Public visible output](02d-embedded-published-reader.md#host-admission-for-recorded-reads--2026-12-14)
  already contains compact live rows. Preserve its supported type set,
  charge shared Arrow backing capacity once, and count initialized bytes
  separately. Its wrapper carries the batch slot for zero columns. Keep
  per-plan and optional shared Reader admission independent of scan helpers.
* Private indexed output can still contain deleted rows. Never expose it
  as a public visible batch. Detach flat buffers from decoder storage and
  charge each copy, even when different arrays overlap. Move the existing
  live indices and fund their full capacity through the last slice.
  The [helper adapter](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/scan_helpers/output.rs)
  checks the queue limit before debiting the pool.
  Leave the unbudgeted queue on its existing path.

Keep the input column vector for the output only when its capacity
equals the projection width. Clear source array references before
requesting credit. Release oversized vectors at that point and
allocate replacement slots only after admission. For mixed arrays,
store each first output index in the identity map. Allocate
an order vector only if an identity repeats. Build each funded array
directly in its first output slot, then share that array at later
occurrences. Equal values in different arrays are still distinct.

**2026-12-31 · One array.** If every column points to one
Arrow array, plan it once without filling the identity map or
order vector. After admission, build the retained array once
and share it across the full schema width. Stop the initial
comparison at the first distinct array. Different slices of
the same backing still get separate output arrays. Test zero,
one, repeated and mixed columns under both charging policies.

**2026-12-30 · Late repeats.** Store only the suffix starting at
the first repeat. Keep absolute output indices. After 1,024 distinct
arrays, append a repeat, a new array and two repeats. Require four
entries in both compact and detached plans. Check that delivery
restores the column order and shares each repeated array.

The tests cover compact and detached arrays, repeated columns
interleaved with new ones, excess capacity and refusal. This does
not charge schema metadata, column slots or planning scratch to the
payload grant. Retained buffer and index charges remain unchanged.

Run the [ownership tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/retained_batch/ownership_tests.rs)
also without host integration. The Linux owner tests still exercise the
scripted PostgreSQL adapter.

Move the compact array's buffers into their grant owners. For a
detached array, install each aligned copy in its original vector
slot. Rebuild through Arrow validation. Keep the data offset and
the validity bitmap's own bit offset. The visible and helper paths
retain the same whole-batch charging and release rules.

On the pinned Rust build check that both paths reuse the vector
slots. Exercise a UTF-8 array with a data offset of one and a
validity offset of three. Check the values, NULL and release of
the last validity reference. Reusing slots does not eliminate
the detached payload copy.

### Backend-issued execution credit (S4h)

The [06h threading contract](06h-lake-io-frame.md#decision) applies to
the [private pool](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/scan_helpers/pool.rs).
With the budget enabled, a nonempty scripted pool needs an explicit
execution byte limit independent of its queue limit. The backend reserves
that entire amount once before starting any worker. Refuse a zero limit
or an unfunded request before dispatch. Empty pools and requests cancelled
before launch take no grant.

* Install only local execution credit on a funded worker. No worker,
  funded or not, takes part in the owner's ledger or refreshes its address,
  even through a captured client. A funded worker has no access to the
  backend's instance cache or permission to spend retention credit. An
  unbudgeted one [reads through that cache](#reading-through-the-caches--2026-12-22)
  since 2026-12-22, which this rule first forbade.
* Use the [read window counter](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/read.rs)
  for atomic debits shared by all workers in the pool. Refuse a shortfall
  immediately without publishing output or requesting more from the
  owner. Dropping a debit makes its bytes reusable in that pool.
* Keep the entire grant through join and the last outstanding debit,
  whichever comes later. A single retained slice can therefore keep the
  entire pool charged. Cancellation and partial startup join every started
  worker. The final drop only queues a receipt for the backend, even on
  another pool's worker. The backend handles retry and owner replacement.

The [Linux fixtures](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/helper_output_tests.rs)
check funding at spawn, competing debits, cancellation on a full queue,
partial startup and final release across pools. Keep real budgeted plans
and budgeted SQL helpers disabled. Public Reader output stays under
`ReaderAdmission`.

**2026-12-31 · F5 backend grant.** In the scripted
Linux pool, replay `reader-f5-helper-v1.json`. A 128-byte
owner must show one 72-byte backend grant before worker startup.
The queue limit is 64. Give the helper a known owner address
and the same client that the caller registered successfully.
Require owner operations to decline. After a 40-byte local
debit the worker must refuse 33 even though the backend has 56
bytes free. Spend the remaining 32, then release and reuse 40.

After join the backend still owes one release. Flush it and
require all 128 bytes available. A 71-byte owner must refuse
startup with a single refusal, no worker and no pending release.
This test does not enable budgeted scans.

**2026-12-31 · F5 grant at helper exit.** Use
`reader-f5-helper-terminal-v1.json` with a scripted Linux worker,
a 56-byte grant and one 28-byte queue slot. Keep only the first
batch's slice at index 1. Let the worker queue the second batch.
Return a denial, panic or cancel on the caller before draining.
Require the matching terminal error once followed by end of
stream. After join and caller flush, the slice must still hold
the whole grant and read as 2. Drop it on another thread, check
for exactly one pending receipt and flush it on the caller.
Reacquire the full grant. Both budgeted startup refusals remain.

**2026-12-31 · F6 caller probe.** In the Rust FFI
fixture use `reader-f6-probe-v1.json`. Before the grant,
request an open without reading. Hold the read and cancel on
the second caller probe that sees it held. Check for no probe
on another thread. The failed open reports cancellation.
Two pairs of cell reads and pulls must return the same error
without polling again or sending another request. Check that
stop releases the pool and a new begin still sees interruption.
This verifies handle behavior. Range credit has its own test.

**2026-12-31 · Count owner connections.** Have the Linux
test owner count each accepted socket, including status reads.
After a synchronous status reply, get the count on a separate
test channel between service calls. Verify that registration
and another status read add two connections even with unchanged
balances. Between the pre-spawn check and the post-join check
require only the latter status connection. Require the same
between consecutive checks of retained output, including the
last cross-thread drop, on both idle and full ledgers. This
observes connections to this owner, not failed local attempts
or calls to other services.

**2026-12-31 · Unbudgeted worker connections.** Share
the caller registration control with the funded test. Require
the successful registration and the next status read to add
two connections without changing the idle ledger. With the
budget off, give a separate worker the address and client.
Check that lookup, registration, reservation and release all
decline. Observe completion on that worker. The caller's final
status must be the only new connection and report the original
balances. Keep the task free of cache reads so that permitted
cache traffic stays outside this check.

**2026-12-31 · Interrupted first open.** In the Rust FFI test
wait for the first request for a grant. Clear any earlier error text
before setting the one-shot caller probe. Check fresh diagnostics separately on a repeated pull and on
the first valid grant. After the probe clears, require a stale
grant to fail and the next pull to keep the cancellation error.
Check stop and verify no further origin request on either path.
On the same session a fresh handle must deliver a batch and
advance the request counter. This exercises the local fixture.

### Caller column views in funded pools (S4i)

Before starting a funded pool, set aside part of its execution grant for
one borrowed PostgreSQL batch view. Refuse a caller share larger than the
grant before contacting the owner. Producers cannot spend this share,
even when batches of other files fill the queue first.
A zero-column view needs no additional bytes for column storage.

The [PostgreSQL adapter](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/ffi/column_budget.rs)
checks the full view before building any column. Count each occurrence of
a projected field and all physical rows, including rows absent from the
live index. Check each allocation size and the sum for overflow.

* Include the Rust and C column descriptor vectors, null flags, expanded
  booleans, widened values and timestamp conversions. Count binary spans
  while borrowing their bytes. Already funded Arrow backing and the live
  index keep their existing charge.
* Include spans, and for a decimal column in text form its string
  descriptors and rendered bytes. Count the text form if any non-null value
  of the batch cannot fit the narrow representation. The conversion looks at
  live rows only, so it may still take the narrow form. Release the
  speculative integer vector before allocating the larger representation.
  *(Superseded 2026-12-23: a text column also counted a string descriptor
  and a copy of its UTF-8 bytes for each row. A text value is read from the
  Arrow batch since then.)*
* Refuse a shortfall or a renderer without a bound. The
  [caller](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/ffi/scan_helpers.rs)
  frees vector capacity and invalidates prior pointers on the next pull
  or stop. On failure, return no batch, join workers and keep the error
  terminal. Reuse the reserved share across successful pulls.

These bounds cover the requested capacities of column vectors and string
contents in the scripted path. Allocator overhead, error messages, the
plan storage, metadata, worker conversion, decoder scratch, other temporary
storage and PostgreSQL slot conversion remain outside this calculation.
The row filter runs on the Arrow columns before any conversion, so a row it
excludes is not checked for conversion, while these bounds still count every
physical row. Keep real budgeted helper plans ineligible pending the
remaining gates. *(Superseded 2026-12-23: the worker checked conversion
before its row filter.)*

### Sharing one admitted inventory with helpers (S4j)

The [Reader](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_binding/read_task.rs)
keeps the ordered scan plan, selected Iceberg schema, loaded delete
membership, base predicate and guarded row-group restriction together.
A caller and its local helper pools reference one inventory for the
lifetime of that admission. Independent admissions get separate inventories.
The original session may close first. The last reference releases the
inventory. Individual opens still derive the deletes applicable to that
file and sequence. Standalone [published tiles](02d-embedded-published-reader.md)
already share their prepared plan and keep the inventory inside it.

* Decide physical coverage before issuing work. Only an exclusively
  owned inventory can be pruned in place. Reject a late restriction while
  another plan holds the inventory, preserving task indexes, row totals,
  delete membership and predicates. Do not copy the inventory to apply it.
* Install, replace or clear the guard only on an exclusive inventory.
  Also require exclusive ownership to add a predicate that retains
  every task, including on mixed managed reads. Always wrap an
  installed guard in `PruningOnly`. Keep the per-file
  schema checks. A helper shares both prepared trees by reference.
  [Late join bounds](#borrow-predicates-during-file-open) remain separate
  so that they can change between opens. A worker export owns its
  predicates and import creates an independent inventory. An older
  export without a guard still imports without one.
* Give each helper pool its own root with its Rust cancellation token.
  Keep host probes, storage credentials and cache clients outside the
  shared inventory. Preserve the serial fallback and existing eligibility
  checks. Parallel PostgreSQL processes still use the owned plan export
  and supply their own credentials. Import grants no helper eligibility.
* The [signed fixture](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_task_tests/scan_helpers.rs)
  checks position and equality deletes after session exit and independent
  cancellation. The [pruning tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_task_tests/integer_filter.rs)
  cover late refusal and private in-place selection.

Sharing removes the per-pool copies of tasks, loaded deletes, prepared
predicates and the selected schema, including nested fields and initial
defaults. The schema test drops the original and one of two helpers.
The remaining helper must still export the original bytes. An independent
admission, worker export and import each own their schema.

Keep the field names, IDs, types, allowed absences and private
delete keys with that schema. Only the maps move into the inventory.
Roots, field mode and cancellation stay local. Legacy inventories
have empty map headers. Worker exports own the absence and private
key lists. Import rebuilds the maps for a complete scope, refuses a
partial scope and ignores stray lists on an unscoped plan.

Scoped helper fixtures check sharing, independent admissions and
worker imports. After the caller exits, the surviving helper exports
the same bytes and still refuses private keys in the projection.
These tests grant no new helper eligibility.

Before enabling budgeted plans, charge the inventory through its last
reference and bound remaining allocations, including scoped field maps,
projection, compiled rules and root state. Until
then a budgeted scan starts no helper.

### Owning projection names once (S4k)

The [PostgreSQL interface](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/ffi/scan_helpers.rs)
parses the projection after the budget check. The input C string may
be released when begin returns. Move the vector and its decoded strings
into the
[helper plan](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/scan_helpers/unit.rs).
The pool retains this plan through the last caller conversion, even if
the session has closed and the workers have joined. Borrow the names
from that plan when reporting a column error. Preserve order, duplicates,
empty projections and escaped UTF-8 names. The serial ABI and published
Reader's field-ID selection are unchanged.

The [ownership test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_task_tests/scan_helpers.rs)
checks that the vector and its strings keep their original storage
through a two-file scan. A separate caller test injects invalid text
after worker shutdown to check the precise decoded name in the error.

Input length alone cannot bound parser scratch or the retained vector
and string capacities. Each file open still builds a list of borrowed
names. A funded path must check bounds before parsing or allocating
and account for these lifetimes separately. Real budgeted plans remain
ineligible.

### Refusing unsupported budgets before projection work (S4l)

The [helper plan](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/scan_helpers/unit.rs)
owns the budget eligibility check. Direct Rust construction enforces it.
The [host interface](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/ffi/scan_helpers.rs)
also checks before preparing inputs. Begin checks the session, converts
the byte limit and polls cancellation first. If the tracked budget is
enabled, return zero and report `scan helper admission refused` before
reading the projection, obtaining a request semaphore or starting a pool.
This takes precedence over malformed JSON and a conflicting request limit.
Do not contact the memory owner or open storage for that refusal.

For an eligible plan with the budget off, malformed JSON still reports
`invalid scan helper projection`. A valid projection can still encounter
an incompatible request limit. The
[admission test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/ffi/scan_helpers_tests.rs)
traces decoder, token and pool setup, checks signed storage requests
and, on Linux, checks owner lookup with no cached address. The same
session can start and pull after the budget is disabled in the fixture.

This guard leaves scripted funding tests, the serial ABI and published
Reader admission unchanged. Real budgeted plans still require bounds
before their first allocation.

### Skipping files before helper opens (S4m)

The [Reader](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_binding/read_task.rs)
uses the same manifest and partition evidence for serial task checks and
helper scheduling. An absent hint keeps every task. Where the evidence
cannot exclude a file, keep it. A [helper plan](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/scan_helpers/unit.rs)
uses the join predicate it was given at begin, or the one that
[arrived later](#managed-scans-on-helpers--2026-12-22), for each file it opens.
Keep the shared inventory intact. Output file indexes, delete positions
and row offsets still refer to the original scan.

* Before requesting a permit, the calling thread skips excluded tasks.
  Poll for interruption at most 128 skipped tasks apart and at the end
  of an excluded tail, outside the queue lock. A skipped task consumes
  no permit, sends no storage request and cannot enable speculation.
* Each [pool](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/scan_helpers/pool.rs)
  requests one eligible file until visible output. Later requests name one
  eligible file for each idle worker and pass over excluded files between
  them. Tiles and file formats do not end a request. Repeated pulls
  preserve the request. A grant authorizes the first files of the request.
  The rest stay chosen for the next one. Workers keep the original file
  indexes. Once no file is left to choose or grant, including after an
  excluded tail, the waiting workers end without another grant.
* The [signed fixtures](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_task_tests/scan_helpers.rs)
  exercise idle workers, cancellation and an entirely excluded inventory.
  The [ABI test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/ffi/scan_helpers_tests.rs)
  compares serial and helper indexes across a session rewind, missing
  bounds, partial grants, repeated projections and both delete kinds.

A session rewind cannot update an existing pool's predicate. PostgreSQL
owns build completion, hint retirement, skip counters and the unpruned
retry when a probe still owes its first slot. The first bounds of a pass may
reach a running pool, since they only skip more. Stop and join before
withdrawing or replacing bounds, and before a rescan. Real budgeted plans
stay disabled.

### Per-scan pruning observations (S4n)

An empty scan alone cannot tell PostgreSQL whether a join hint could
have hidden the first probe row. The [pool](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/scan_helpers/pool.rs)
keeps four cumulative counts for one pass under its existing queue lock.

* Count an excluded file once, when the caller passes it while choosing
  files for idle workers. That can be before the files ahead of it are
  read. Repeating a permit request counts nothing again, and stopping
  early leaves the unvisited suffix uncounted.
* Count a successful cursor open once at acknowledgement. Include the
  Reader's total and pruned row groups at that point, even if the file
  never emits a batch. File counts refer to original task indexes and
  are bounded by the inventory length. If a group sum overflows, the
  snapshot becomes unavailable for the rest of the pass.

On the creating thread, [`pg_datalake_scan_helpers_stats`](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/ffi/scan_helpers.rs)
copies the counters without advancing the scan or invalidating its
borrowed batch. A live snapshot can include authorized opens ahead of
the current batch. Only successful EOF makes it final. A null output,
unknown handle, busy registry, failure, cancellation or unavailable
snapshot returns false and clears any supplied output. Never infer an
empty scan from that result.

The [serial comparison](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_task_tests/scan_helpers.rs)
distinguishes a skipped file, a pruned group and rows removed by
deletes at identical empty EOF. The [ABI tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/ffi/scan_helpers_tests.rs)
also cover partial grants, independent handles and a fresh pass after
stop and rewind. The PostgreSQL consumer must take the final
snapshot before stop, apply the counts once and leave first-slot retry
to [the join filter](../../../src/backend/access/lakehouse/join_filter.c).
A later slice routes SQL scans here.

### Finishing a helper pass in PostgreSQL (S4o)

The fork's [pass descriptor](../../../src/backend/access/lakehouse/scan_helper_admission.h)
binds the handle returned by begin to the live scan session, its optional
join filter and the counters the caller maintains. Keep the original
handle even if a later pass reuses the grant. Supply distinct counter
destinations that live through finish. The FDW tracks opened files,
groups examined and pruned, and its empty-probe retry flag. The managed
scan with a join filter needs only the pruned group count.

After a successful helper EOF, call [finish](../../../src/backend/access/lakehouse/scan_helper_admission.c)
once. A stale or repeated completion raises an error before it touches
another grant. Copy the snapshot while the handle is live, then stop and
join before changing any scan state. A failed stop keeps the grant for
cleanup. Check interrupts before applying the snapshot. Missing counters
or overflow fail the scan without adding partial totals. On early close,
read failure or rescan, use release alone. A SQL scan first adds what a
live snapshot shows of files opened and skipped. It tells finish which skipped
files it has added, and keeps its own total of opened ones. Never use a partial snapshot as evidence for a retry.

The [join filter](../../../src/backend/access/lakehouse/join_filter.c)
still decides whether the probe owes a first slot and needs another pass.
Use its skipped-file count and the current pass's pruned groups. On retry,
set the FDW marker if supplied and rewind the session. The caller must
restart at task zero with a fresh handle before considering EOF or any
managed staged rows. The caller owns first-slot state, including the
distinction between a delivered slot and a batch hidden by tombstones.

The [backend fixture](../../../src/test/lakehouse/fixtures/scan-helper-admission.c)
uses the production join decision and admission code with scripted Rust
calls. It checks both sets of counters, file and group exclusions, empty
input after deletes, an already delivered slot, stale completion, failed
stop and overflow. [Two sessions](../../../src/test/lakehouse/fixtures/scan-helper-admission.py)
exercise cancellation at the final snapshot and independent grants.
The [managed scan](#managed-scans-on-helpers--2026-12-22) covers rescans,
uncommitted changes and per-file telemetry from SQL.

### Remembering the statement's parallel plan (S4p)

A serial managed scan can sit beside a Gather. A staged row, a
suspended portal or an executor decision can keep the whole run local.
The absence of launched workers cannot turn that original plan into a
serial statement for helper admission.

At [managed scan initialization](../../../src/backend/access/lakehouse/managed_scan.c)
classify the original statement and node together, before the executor
run hook can suppress workers. Keep the answer on the execution
state across pulls and rescans. For a local run, clear `parallelModeNeeded`
only on a shallow copy of the statement header in the query context.
Restore the `QueryDesc` pointer even on error. The executor state and
recursive executions of the same cached plan retain the original flag.
Capture alone opens no file and reserves no helpers. The scan passes that
saved decision at first demand. A foreign scan makes the same decision when it
begins.

The [permit check](../../../src/backend/access/lakehouse/scan_helper_admission.c)
accepts only an explicitly serial classification. A missing statement or
node fails closed. The existing checks for a parallel worker or active
parallel mode remain in force. When `lakehouse.scan_helpers` is positive,
`EXPLAIN (ANALYZE, VERBOSE)` reports `Lakehouse Helper Plan` on managed
custom scans. It describes the original plan only.

The [admission fixture](../../../src/test/lakehouse/fixtures/scan-helper-admission.c)
masks the statement flag after classification and checks the actual
permit count. The [managed SQL fixture](../../../src/test/lakehouse/fixtures/managed-parallel-check.py)
exercises mixed plans, staged rows with zero workers, recursive generic plans,
LIMIT 0 and suspended portals with helpers requested.

### Linux backend lifecycle probe (S4q)

Run the [backend fixture](../../../src/test/lakehouse/fixtures/scan-helper-backend.py)
on the assertion-enabled fork. It starts a private, socket-only server
for each of two builds of the same [test module](../../../src/test/lakehouse/fixtures/scan-helper-backend.c).
The normal Meson library must refuse the fixture cut before opening any
data file. A separate Cargo target enables the existing test admission
for a non-replayed, certified managed cut using
`pgdatalake_backend_fixture` and debug assertions. Keep this artifact
out of the installed modules. The switch is separate from Cargo features
and cannot be selected by `--all-features`.

The fixture fixes the CPU count, serves six local Parquet objects over
loopback and observes the real exit drain before it returns to the host.
The scan uses the actual reader, pool, open permits, reset callbacks and
interrupt probe. Require the following observations.

* Count the Linux tasks and inspect signal masks with two paused portals.
  Check that the leader retains its mask, workers block PostgreSQL signals,
  closing one cursor leaves the other's workers and rollback joins the rest.
* Cancel a blocked data read before releasing the reply. Corrupt a file
  and compare the errors on two pulls. Require single-threaded recovery,
  exact row counts on retry and successful `COPY TO PROGRAM` both after
  teardown and wrapping a scan.
* Hold three of five server permits until the owning backend exits.
  After Rust drains and before returning permits, observe only that
  backend's main thread and at most two permits for its peer. The peer
  can take three again after exit.

For the private row-identity check, pin two 2,051-row files once. Apply
v2 position deletes that leave five rows per file, including physical
positions 2,047 and 2,048. Save each serial
[synthetic TID](../../../src/backend/access/lakehouse/lakehouse_tid.h),
rewind the same session and match the helper rows to it by TID. Require a
sparse selection in a later batch. Use the batch-local live index for the
score column and add the batch start for the file position. The stored
score must equal the decoded file number times 2,051 plus the decoded
position. In each file the boundary pair must occupy offsets 2,048 and
1 on successive blocks. The initial count-only control returned ten
survivors where the probe expects four boundary hits. Dropping the
batch start or substituting a dense ordinal for the sparse index each
failed the serial comparison in a separate negative control.

Extend the same private check to ten copied heap tuples. The original
TID probe returned four boundary hits when the slot test expected ten
copies. Keep the four-hit assertion and check every survivor. Project
`score` and `label` in both passes. On the backend, use a temporary
table's descriptor and the [batch mapper](../../../src/backend/access/lakehouse/batch_fill.c)
for bigint and nullable text. Publish each row through the same
[slot function](../../../src/backend/access/lakehouse/lakehouse_slot.h)
as the TableAM. Reset the per-row context before `ExecCopySlotHeapTuple`.
After EOF, release the helper grant, drop the slot and delete the scratch
context. Check each copy's `t_self` against the serial TID and its
`t_tableOid` against the temporary relation. Read the attributes with
`heap_getattr`. Require the physical score and a matching label, with a
null label at position 2,048 in each file.

Map the same physical score into a third text attribute. Require
real fallback selection, render the live cell on the calling thread
and pass it through PostgreSQL's text input function. Check the
result against the decimal score after teardown. The two-column
probe rejected this extra attribute before fallback was added.
The first two live scores are 12 and 1,026. Use a third attribute
of varchar(1) and then varchar(3) to fail after zero and one heap
copies respectively. Require the same SQLSTATE and primary message
as PostgreSQL COPY with those values and type limits. After each
failure roll back the savepoint, check that the helper threads have
exited and explicitly retry with an unrestricted text column. Require
one catalog lookup per attempt and all ten rows on the retry. This
tests the input function and its cleanup before any result escapes
the probe. It does not test an executor retry after a visible row.
Funded conversion and pending transaction changes remain untested here.
This qualifies the numeric loopback fixture only. Hostname resolution,
forks with suspended scans, ongoing
authorization and memory admission need their own evidence. The
[managed scan](#managed-scans-on-helpers--2026-12-22) has its own parity test.

### Queue width and first demand (S4r)

Before requesting CPU permits, bound useful concurrency by the actual
task count and the queue. A worker needs at least one batch slot and one
byte. The [Rust capacity function](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/ffi/scan_helpers.rs)
uses the same rule as [pool startup](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/scan_helpers/pool.rs).
This upper bound reserves nothing. No new PostgreSQL setting or Reader default is required.

The [host startup routine](../../../src/backend/access/lakehouse/scan_helper_admission.c)
takes a live session and a single set of queue limits. PostgreSQL caps
the Reader's capacity by the requested CPUs, available participants and
DSM permits. Zero means no grant. A positive return is the number of
workers granted and the grant already owns the new handle. If Rust
returns no handle, unregister cleanup and return the permits immediately.
Report that failed begin separately from an unavailable grant. The
caller retains the session and decides how to handle the diagnostic.

* The [scripted host](../../../src/test/lakehouse/fixtures/scan-helper-admission.c)
  verifies startup arguments, failed begin, reuse and duplicate start.
  The [live probe](../../../src/test/lakehouse/fixtures/scan-helper-backend.py)
  requests three workers with two queue slots and leaves one permit
  for the second cursor. It also exercises a three-slot queue with
  two and three permits available.
* The [signed helper tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_task_tests/scan_helpers.rs)
  supply a [range parent](06l-scan-controls.md#process-local-range-admission-2026-12-21)
  independently of the host request limit. Refuse an oversized range
  before dispatch. Cancelling one pool while a response is held must
  release both kinds of capacity and leave the sibling scan usable.
  This does not select an SQL range budget or authorize production
  helper scans.

### Worker conversion and live row indices (S4s)

A worker uses typed column views to validate the values of the rows that
its row filter and the deletes leave. *(Superseded 2026-12-23: the row
filter read these views too. It runs on the Arrow batch before them.)*
Without a memory budget the views travel with the batch, and the caller
returns those. In a funded pool the arrays are copied, so the worker drops
its views and the caller later builds its own. *(Superseded 2026-12-23: the
caller built its own views in every pool.)* Use
[one Rust size calculation](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet/column_budget.rs)
for both. Only the [PostgreSQL adapter](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/ffi/column_budget.rs)
adds C descriptors. Its reserved caller share remains separate.

* Before checking deletes, reserve one index slot per physical row
  from local execution credit. Reuse this vector for the filtered
  result. Dropping a skipped batch returns its reservation. At
  [transfer](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/scan_helpers/output.rs),
  check the full queue charge and debit only the unpaid bytes. The shared
  grant now includes both debits. Hold both until the last retained
  array or index slice drops. Scripted inputs without prior credit
  still pay the whole amount at transfer.
* On refusal, free the live index before returning its credit. A
  sibling can spend returned bytes immediately. Keep the vector and
  its reservation together through view admission. Retain a share of
  the reservation outside the transfer until the vector has either
  been freed or acquired its shared grant. Verify the order on view,
  queue and extra-credit refusal as well as on successful transfer.
  On x86-64 Linux with glibc, pass the unoptimized Rust unit test
  executable with debug symbols to the optional
  [GDB probe](../../../src/test/lakehouse/fixtures/scan-helper-index-order.py).
  It follows the allocation across moves and checks seven free
  and refund pairs. Use the same source revision for the probe and binary.
* A funded worker debits its pool before constructing any column.
  Charge each projected occurrence and all physical rows, including
  deleted rows when a batch has survivors. Skip private equality keys.
  An empty projection costs zero view bytes. An entirely deleted batch
  skips conversion.
* Keep the debit through conversion. Drop the views
  before returning the credit. An unknown size, arithmetic overflow or
  shortfall terminates the cursor before conversion. A conversion error
  also ends the cursor and returns the credit. Neither path contacts
  the backend owner.
* [Scripted worker tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet/helper_view_tests.rs)
  exercise exact and short funding, competing debits, filters, hidden
  columns and conversion errors. The [transfer test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/scan_helpers/pool/tests.rs)
  holds each kind of slice last and checks recovery on queue and
  credit refusal. Decoder scratch, projection storage, allocator
  overhead and error strings are outside this calculation. Real budgeted helper plans remain
  closed to helpers.

### Check read eligibility before helper setup (S4t)

The [prepared read](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_binding/read_task.rs)
decides whether helpers can supply its cut, and names the reason if not.
Use that decision both before the [host interface](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/ffi/scan_helpers.rs)
decodes projection names and when Rust builds the helper snapshot.
Check the session, byte limit and cancellation first as in S4l. An
ineligible read returns `scan helper admission refused` before projection
decoding, request admission or pool startup. The [tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/ffi/scan_helpers_tests.rs)
cover worker import and recorded data with invalid input and a
conflicting request limit.

Keep the bound root and its original per-object or scan authority.
A helper with a scan handle shares its template. Every open still
checks the root and attaches the pool's own cancellation token. Ending
the source session or cancelling another pool cannot revoke that handle.
A statement handle belongs to an unbound scan. Reject an inconsistent
combination with a bound root before it can fall back to a new open.

This check granted no new eligibility. The [managed scan](#managed-scans-on-helpers--2026-12-22)
and the [foreign scan](#foreign-scans-on-helpers--2026-12-22) later qualified
by their own rule. Worker imports and recorded reads remain ineligible. A
static grant or an existing cancellation token on a bound root still prevents
helper setup.

### Check grants on resume and fund per-file projection references (S4u)

The [host](../../../src/backend/access/lakehouse/scan_helper_admission.c)
binds a backend authorization check and its scan-owned context to each
private helper grant. Require a positive check before Rust begin, before
each pull, after acquiring file permits immediately before dispatch, and
before publishing a batch or EOF. Only the backend calls it, outside Rust.
It must not open files or change admission state. The Rust interrupt
probe remains separate and cannot throw. A file added to a wave while others
open goes under the check made when that wave was dispatched. Its rows still
need the check before publishing.

In the [pull loop](../../../src/backend/access/lakehouse/reader_admission.c)
reject a stale pass before touching a replacement grant. On denial, release
any open permits and stop the matching pool before reporting SQLSTATE
`42501`. If stop fails, retain the charge for cleanup. Keep a returned
storage failure intact. Never retry from the start after denial.
[Scripted checks](../../../src/test/lakehouse/fixtures/scan-helper-admission.c)
cover missing authority, loss on resume or during a pull, failed stop,
storage failure and replacement. In the [Linux backend fixture](../../../src/test/lakehouse/fixtures/scan-helper-backend.py)
revoke one suspended portal. Its next fetch must make no new request.
After savepoint rollback, reuse its permit and finish the other portal.
Separately run `COPY TO PROGRAM` with three helpers across two suspended
portals. Check the parent thread IDs from the child, the IDs and signal
masks on return, child exit and all 3,072 scores per portal through EOF.
This covers the fixture's local fork and exec path only.

A [funded helper](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/scan_helpers/unit.rs)
reserves local execution credit for one borrowed name reference per
projected occurrence before allocating the temporary vector. Hold this
credit across task lookup and the overlapping read window. Drop the
vector before returning its credit, including on error or unwind, and
before reporting a successful open. Empty projections need no debit.
The tests distinguish exact funding from one byte short, including
duplicates, overflow and cancellation.

The fixture supplies simulated authority. A SQL scan was
authorized before it began, as in a serial read. No funded real plan becomes
eligible here. Retained cursor names and
indices, plan and parser storage, decoded input and decoder scratch still
need bounds.

### Retire a private helper pass before rescan (S4v)

A [backend rescan](../../../src/backend/access/lakehouse/scan_helper_admission.c)
uses the original pass handle. Declare a zero handle only for an idle
scan. On begin bind the grant to the original session. Reject a different
session before pull, EOF accounting or rescan, without changing either
scan. EOF accounting and live rescan require the original live session.
A caller that frees the session after begin clears the grant's borrowed
pointer first and uses only handle-based pulls and release. Successful
release clears the binding. Failed stop keeps it for retry.

Discard all borrowed batch
pointers before calling. A stale request must leave the replacement
grant, counters, join hint and cursor untouched. If stop fails, retain
the grant and cleanup callback without resetting either scan state.
On a successful stop check interrupts, rescan the optional parent join
filter, then rewind the retained session's file-open state. Before first
demand there may be no session to rewind. A partial snapshot counts only the
files opened, their row groups and the files skipped so far. It never decides the next pass.
The caller resets its own slot and task position. New demand requires
another authorization check and a fresh grant before any file opens.

The [scripted probe](../../../src/test/lakehouse/fixtures/scan-helper-admission.c)
observes the order of stop, join-filter reset and rewind, including failed
stop and late rescan of a replaced pass. The [live fixture](../../../src/test/lakehouse/fixtures/scan-helper-backend.py)
consumes a partial pass, retains the session, and starts a new pass
at file zero with a different handle. Test the initial pass both
without a hint and with the score range 512 through 2,047 installed
before startup. The range must shift its first batch from file zero
to file one. Without the hint the new control saw file zero. After
rewind check all 3,072 scores and one catalog table lookup across
both passes, including files outside the initial range. A separate
case denies the second begin. All helpers must exit in each case.

A serial build rescan can also invalidate a bound on a sibling probe.
If a probe face supplies a stop callback, call it before retiring the
active binding or clearing the session hint. On refusal, raise an error
with the binding and old handle intact for cleanup. The live fixture
observes zero clears on refusal, then one clear on the correct session
after the old grant is gone. A second, suspended portal keeps its own
workers and cursor. Both SQL scans supply this callback too.
The probe owner still decides when it is safe to rewind. This check
does not authorize restarting after visible output or cover shared
parallel hash state.

These checks exercise a private helper pass. In SQL each
scan owns its session, slot and task state, and retires every affected probe
when a shared join build changes.

### Keep projection credit through cursor drop (S4v)

The [projected Parquet cursor](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs)
owns a vector of names, a vector of column indices and the UTF-8 bytes
of each copied name. On a funded helper, check both vector layouts and
the sum of all payload sizes before allocating either vector. Charge
each occurrence, including duplicates. An empty projection costs zero.
Hold local execution credit until both vectors drop, even if the cursor
discards the batches earlier. On error or unwind, free the storage before
returning its credit.

The [worker test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/scan_helpers/unit.rs)
overlaps this debit with the S4u references and the minimum read window.
One byte short prevents the opened callback. At exact funding the callback
can reuse only the temporary references. Cancellation and a callback panic
restore all credit. Cursor tests cover a duplicated multibyte name, an
overlapping empty cursor, early batch disposal and overflow. This covers
only the two retained projection vectors on the projected helper path.
Plan storage, missing-field and equality-delete maps, eager validation,
decoded inputs and decoder scratch remain separate.

### Reserve the equality-delete index map (S4x)

On a funded helper the projected cursor reserves the outer vector of
equality layouts and one index slice per layout in the same debit as
S4v. Count the layouts used by the shared Parquet reader. Tuples
that share one set of indices pay for those indices once.
Check each allocation layout and the total before allocating any of
these vectors. Count each column occurrence, including private keys
outside the output projection. Hold the debit after batch disposal
through release of the last index vector. A cursor without equality
keys pays no additional bytes.

The [cursor test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs)
uses an empty projection and two keys of different widths. One byte
short prevents open. Exact funding keeps the middle row, returns the
window at EOF and refunds the map on cursor drop. This covers index
storage only. Input delete tuples, missing fields, plan copies and
decoder memory still require independent bounds.

### Release the previous batch before decoding the next (S4x)

The shared Parquet cursor drops its reference to the previous batch
before each decoder pull, including pulls within one advance after an
empty or fully deleted batch. Preserve the prior start and row count for
absolute file positions. A pending slice across a pruned gap and a
helper's queued projection retain their own references to shared Arrow
buffers. Views borrowed from the cursor still expire on the next advance.

The cursor tests check array ownership at decoder entry after filtering
and deletes, including the final pull for EOF or cancellation. The
[helper test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet/helper_view_tests.rs)
holds a projected column across cursor close and checks that the private
column has already dropped at the EOF pull. This removes one source of
overlap. Decoded input and decoder scratch still need separate bounds.

### Fund selected row runs on a helper (S4y)

When row-group pruning builds the [file position map](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet/row_positions.rs),
a funded helper counts adjacent nonempty selected ranges as one run.
Validate the file and group row counts, check the layout of the run
deque and debit local execution credit before allocating it. Empty
selections cost zero. Other readers keep a single pass over the groups.

Keep the debit until the deque drops, including when the last run has
been popped. The cursor test splits one physical batch across a gap,
checks absolute positions after deletes, and uses the pending tail
without another decoder pull. One byte short refuses the two runs.
Exact funding returns on EOF, early discard or terminal decode error.

This covers the deque's requested storage only. Account for its overlap
with the group index list during reader construction.

### Fund initial defaults on a helper

When a funded helper [augments a batch](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs)
with an absent field's initial default, check the buffer layouts and
reserve local execution credit before allocation. Count physical rows
before deletes, including private equality keys. Build the Arrow buffers
directly without a temporary vector of optional values or a validity
bitmap. Repeated projections share the same missing field.

* Use four bytes per Int32 or Float32 value and eight per Int64 or
  Float64 value. Preserve native alignment.
* Pack Boolean values into one bit per row, rounding up to whole bytes.
  Clear unused bits in the last byte.
* For UTF-8, reserve the repeated payload in bytes plus one signed
  32-bit offset per row and a final offset, including for empty strings.
  Reject a payload exceeding the Arrow offset range. The offset buffer
  and payload share a single reservation until both are released.

The [buffer owner](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/retained_batch/payload.rs)
keeps the debit through the last clone or slice, including after worker
exit. A later refusal releases earlier columns and fails the cursor.
Detached queue copies still need their own simultaneous funding.

The [helper tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet/helper_view_tests.rs)
require 16 bytes for two Int64 rows and another eight for a private
Int32 delete key. Nine Boolean rows require two bytes. Two copies of
`été` require ten payload bytes and twelve offset bytes. Each case
refuses one byte short.

### Fund typed null columns on a helper

If an absent field reads as null, reserve the complete Arrow buffer
layout before building the column. Use the same local credit and shared
buffer ownership as initial defaults. Each typed column needs one
validity bit per physical row, rounded up to whole bytes. Include
private equality keys before applying deletes.

* Reserve the full fixed-width values, including decimal and UUID
  storage. Boolean values need a second, separately rounded bitmap.
* UTF-8 and binary arrays need one zero offset per row plus a final
  offset, even with zero rows. Reserve four bytes per offset or eight
  for large offsets. The payload is empty.

Follow Arrow 60.1's exact-length aligned zeroed allocations. Check
alignment and layout overflow before allocating. Two Int64 rows take
17 bytes and two UTF-8 rows take 13. The last slice, values buffer or
validity bitmap keeps the debit after worker exit. A funded helper
declines layouts with unbounded child storage. Ordinary readers retain
their existing Arrow constructor. Metadata and decoder scratch still
need separate bounds. Real funded helper plans remain ineligible.

### Fund row-group indices on a helper

A funded helper uses the [synchronous Parquet reader](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs).
Check the layout and reserve one index per file group before building
the pruning list or letting Parquet build the default list. If pruning
keeps every group, the temporary list drops before the default list
allocates. Hold this debit through reader construction.

With parquet 60.1 and no Arrow row filter, each projected physical leaf
gets one page iterator with a copy of the kept indices. Check the product
and debit those copies before construction while the source and S4y
runs are live. Count repeated outputs once and include private delete
columns. A zero-leaf projection still needs the source list. Release
copy credit after the reader drops on EOF, error, discard or cursor
close. Recheck this allocation pattern on Parquet upgrades or changes
to filter or decoder selection.

The cursor test prunes 18 of 20 groups, reads two distinct leaves and
checks one byte short, exact funding, early discard and EOF. This covers
requested index storage only. Other decoder scratch, shared Arrow
buffers and plan storage still need independent bounds. Real budgeted
helper plans remain ineligible.

### Fund projected chunk ranges on a helper

Before allocating a [chunk index](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs),
a funded helper checks the footer's physical ranges, including unprojected
columns. Count nonempty ranges and the projected subset. Already ordered,
disjoint ranges need no sort storage. Otherwise check the layout and
reserve a temporary entry for each nonempty physical chunk before sorting.
As in the serial reader, external chunks, invalid offsets or overlap
disable the index. A refused allocation fails the open.

Check both output layouts and reserve one range and one group ordinal per
projected chunk before allocating either vector. These cover every file
group, including those later pruned. The sort reservation overlaps both
vectors during construction. Release it after the temporary array drops.
Hold the map reservation until the final shared read-ahead state drops
both vectors. An empty projection needs neither vector nor sort storage.

The cursor tests cover reversed groups, one byte short during construction,
a retained map after cursor close, repeated projections and private delete
columns. Hidden overlaps and empty chunks match the ordinary index. This
accounts for requested vector storage only. The budgeted path disables
touching-pair prefetch and continued groups. Their storage, footer
metadata, Arrow buffers, other decoder scratch and plans remain outside
this proof. Helper admission and read policies stay unchanged.

### Reserve the temporary Parquet read set on a helper

The [projected reader](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs)
borrows names from the projection and equality-delete keys while it
resolves fields. For each distinct matched name it keeps one reference
and one file ordinal. A root has only one logical name. The number of
slots therefore cannot exceed either the number of roots or the total
number of requested columns, including each private key occurrence
within each layout.

A funded helper takes the smaller capacity, checks both vector layouts
and their sum, and reserves that storage before allocating either vector.
Stop counting keys once the root count is reached. Other callers skip
this count. The debit overlaps the window, chunk and group maps and the
retained projection. After resolving the output and delete indices, drop
both temporary vectors before returning their credit. Cleanup on a failed
lookup or unwind follows the same order.

One byte short prevents lookup of a private key. Exact funding reaches
the original missing-field error and restores the full balance. Cursor
and worker tests cover duplicate outputs, repeated private keys, partial
resolution, cancellation and the final credit available at open.

### Reuse or reserve physical projection roots on a helper

The [Parquet reader](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs)
needs file order for its physical projection and read order for pruning
and mapping names to batch positions. On a funded helper, strictly
increasing matched ordinals already supply both orders. Transfer the
read-set vector into the physical projection under its existing debit.
Empty and single-root lists qualify too.

Otherwise reserve the byte length of the matched ordinal slice before
copying it into a vector of that length. Sort and deduplicate the copy
in place. Repeated names and absent fields contribute no extra entries.
Retain both vectors through the augmented schema and final equality-key
rank lookup. Release the physical vector before refunding its credit.

The cursor test compares both orders with a repeated output and a missing
field. The reordered case refuses one byte short. File order succeeds
without credit for a copy. Worker and private-key tests cover an internal
root preceding an output root.

### Fund the Parquet leaf mask on a helper

After checking every group for external column chunks, a funded helper
uses the sorted physical roots directly. Selecting every root uses
`ProjectionMask::all()` with no mask allocation. For a partial or empty
projection, use `ProjectionMask::leaves` and test each leaf's root against
the sorted list. This avoids a temporary root mask. Parquet 60.1 stores
one Boolean per physical leaf, including leaves of omitted nested roots.
Check the vector layout and reserve the full length before construction.

Hold the debit through chunk planning, pruning and synchronous reader
construction. The reader borrows the mask during build and retains no
copy. Budgeted reads skip the coalescing and continued-group paths that
clone the mask. Recheck these lifetimes when changing decoder selection
or upgrading Parquet.

The cursor test omits a 32-leaf struct and reads the last primitive
leaf. One byte short refuses the open. Exact credit reads the expected
value and refunds the mask at open. Empty projections also release the
mask before returning. Logical schema lookup, absent-field metadata
and plan copies still require independent bounds. Eligibility is unchanged.

### Fund the logical name vector

A funded helper reserves one borrowed string reference per top-level
Arrow field before resolving Parquet names. Check the vector layout
and byte count first. Include omitted fields and unknown IDs even
with no output columns. Names borrow the underlying strings. Count
the references separately from the temporary read set.

Hold this debit through row-group pruning. It overlaps the leaf mask,
chunk map, original group list and any selected row runs. Drop the
vector before returning its credit, including on a failed lookup.
Release it before the reader copies group indices per projected leaf.

The cursor tests withhold one byte, then restore it.
With exact credit, missing field IDs and an unknown private key
still produce their original errors. Keep the mask live through
reader construction even when the group copy exceeds the cost of
the names. The worker test reads a private equality key with
no public columns and checks the surviving row positions
and the final credit balance.

This covers the logical name vector in the projected reader only.
ID maps, lookup scratch, absent-field metadata, decoder storage and
plan copies still need bounds. Real budgeted helpers remain disabled.

### Fund field IDs and string defaults

A funded helper checks the layout and reserves one optional 64-bit
ID per physical Parquet root before allocating the vector. Keep
the debit with the vector. Each lookup, shared predicate check or
pruning pass releases its own vector before returning the credit.
These checks can run even with no output columns.

Walk matching names without collecting their positions. Without a
table column to check, use the first nonempty match directly. With
a table column, check all roots for positive IDs before trusting
any one ID. One missing ID restores name lookup. With complete IDs
check every matching position against the original vector. Preserve
the rename error and the rules for dropped and reused names. A
shared predicate still needs complete IDs and compatible types.
Keep statistics for a dropped field out of pruning on its replacement.

When a file needs a column map, first reserve the combined UTF-8
payload of the optional string defaults it copies. Include fields
outside the projection. Skip required fields and numeric defaults
written as strings. The debit overlaps the projected open and lasts
until the map drops. Account separately for copies of absent values
in the cursor.

Tests withhold one byte for lookup, shared predicate checks and
pruning. Exact credit covers repeated names and mixed IDs. A
synthetic unsupported format stops after the map and before file
access. A second test opens a local Parquet file with no projected
columns and checks the refund before the first batch.

Tree nodes, field names, scoped ID maps, diagnostics, plan copies
and decoder storage still need bounds. Keep real helpers disabled
when the memory budget is on.

### Fund scoped field ID lookups

When scoped name resolution uses IDs, reserve two temporary tables
on a funded helper. One holds an ID and a borrowed name per binding
field. The other has room for an ID and a position per physical root.
Check both array layouts and their sum before allocating either.
Sort in place. The credit overlaps the logical names and returns
after both tables drop, before building the read set. Unscoped reads
and accepted ID-less legacy files skip this work.

Report duplicate binding IDs in name order of the second occurrence.
Check physical roots in file order, including unknown IDs. An earlier
type error must win over a later duplicate. For evolved reads, report
the lowest missing required ID after checking physical roots. An
optional absence still needs the table's admission.

Tests withhold one byte, restore exact credit and check the refund
after success and error. This funds the two lookup vectors only.
Scoped maps on the prepared plan, decoder allocations and escaping
metadata still need bounds. Keep real budgeted helpers disabled.

### Fund absent Parquet fields on a helper

An old file can lack more fields than it has physical roots. At
the first proven absence, reserve a vector of borrowed names before
allocating it. Cap the number of slots at the smaller of the table
column count and the total output and delete column occurrences.
Count each delete layout once, as for the matched read set. Every
absent name needs an entry in the column map. Store it once, even
if several outputs and a delete key use it. Free the vector before
returning credit after the last index lookup or on error.

Before cloning defaults, reserve one `Absence` slot per distinct
missing name and the string or byte payload it copies. Charge these
with the projection through cursor drop, including after batch
disposal. This overlaps the name vector and any file column map.
Arrow batch buffers keep their own lifetimes.

Helper tests cover one byte short, exact credit, a later rename
error and unwinding with only a private delete key. The shared
Arrow reader and the Rust batch adapter agree on survivors with
repeated outputs and with no outputs in both build profiles.
Only host helper tests exercise the debit. No wrapper gains a new
execution path. Account separately for the schema references below.
Real budgeted helpers stay disabled.

### Fund augmented schema references

When Parquet lacks a requested field, the shared Reader builds an
Arrow schema for the physical matches followed by the distinct absent
names. Reuse each selected physical field by reference, including its
metadata. Repeated outputs share a field. Include private delete keys.
A file with no missing fields needs no augmented schema.

For a funded helper, check the sum of those two counts and the array
layout before allocation. Reserve that many `FieldRef` slots twice.
Arrow 60.1 converts the temporary vector to a shared slice while both
allocations are live. Return the temporary credit after conversion.
Keep the slice credit with the projection until the current batch
and the cursor's schema have dropped. Discarding batches alone keeps
the schema. Tests withhold one byte and verify the balance after
open, batch disposal, drop and unwind.

This lifetime depends on the existing callers. The observer borrows
the batch. The visible Arrow result uses the caller's schema. Helper
projection builds a separate slice and shares individual fields.
[Field lifetime tests][field-life] show that an output field can
outlive the projected batch and its buffers. The two debits cover
only the augmented schema's reference slots. Projected schemas,
escaping fields and names, shared allocation headers, nested types,
map nodes, plans and decoder storage still need bounds.
Keep real budgeted helpers disabled.

[field-life]: 06h-lake-io-frame.md#reader-vectors

### Fund private missing fields

File open resolves projected names before equality delete keys. Record
how many distinct missing names came from the projection. The remaining
names belong only to the delete evaluator, even when a key occurs in
multiple layouts. A key also requested as output stays in the first
set. Reuse the physical fields already present in the file.

A funded helper reserves one Arrow `Field` body and the UTF-8 bytes
of its copied name for each distinct private missing field. Check the
sum before building the augmented schema. Hold it with the projection
credit through cursor drop, including after discarding batches. Keep
the two reference arrays and default payloads charged separately.

Tests cover repeated keys, multibyte names, zero outputs, one byte
short, exact credit, drop and unwind. Both Rust profiles check that the
private field expires even when the visible batch survives. An output
field can escape the cursor. Its funding and the remaining bounds
above stay open. Real budgeted helpers remain disabled.

### Fund column map names

When file open needs a column map, both builders copy every pinned
field name. Count required and unprojected fields even for an empty
output. A scoped map also copies each dropped name for private delete
keys. Apply the existing projection checks first. A scoped read that
needs no map spends no map credit.

On a funded helper, add the UTF-8 byte lengths of these names and the
eligible string defaults with checked arithmetic. Reserve the sum
before building the map. Keep it through file open until the map drops.
Tests withhold one byte, check the original format error at exact
credit and verify the overlap with Parquet scratch. Successful open
returns this credit before the first pull.

This covers string contents only. Tree nodes, allocation overhead,
escaping fields, plans and decoder storage still need bounds. Keep
real budgeted helpers disabled.

### Borrow predicates during file open

The PostgreSQL scan session shares an immutable join hint with its
helper plan. Starting the plan or narrowing it shares the accepted
tree, including nested integer lists. An open in progress can finish
with the previous hint. The worker releases its reference on return
from open, before reporting the open or delivering a batch. Failed
opens also release the reference. Rejected offers leave the session
hint intact.

Serial and helper opens use the same [Parquet reader][pred-open].
It borrows the base predicate and join hint. Only the existing file
ID and projected type checks can admit the shared restriction.
Visit these roots in order as one conjunction, including after a
speculative footer read. Any root can exclude a row group. Intersect
page candidates and keep one ordered set of Bloom candidates under
the same file limits. Preserve alternatives within each root.
Pruning-only evidence cannot remove an individual row from a
surviving batch. Both early and final Arrow filters use the same
rule compiler.

For replacement, the PostgreSQL range and completed-key entry points
use one Reader operation. Validate the new restriction first. With
one owner, move the old predicate into a conjunction or append to an
existing conjunction. If a helper plan or open still holds a reference,
copy the old tree before changing it. Keep a chunked set together as one
alternative group. A rejected offer leaves the old snapshot intact.

Both Rust profiles check the four key buffers and pruning at range
edges. The PostgreSQL adapter test holds a previous snapshot across
a successful restriction, invalid offers and an injected panic at
entry. Shared replacements, prepared plans, compiled rules, map nodes,
escaping metadata and decoder storage still need bounds. Retain the
pre-open refusal for real budgeted helpers.

The shared Parquet reader borrows a text literal from the predicate
and both exact text bounds from the footer during a row-group
comparison. Tests check the original three pointers and compare
multibyte strings with common prefixes. An inexact upper bound
still yields an unknown result in this case. This adds no new
page pruning or text type support.

Group OR alternatives while compiling them for early and final
Arrow row filters. Avoid holding a complete intermediate list of
rules and size the outer vector for the emitted groups. In both
profiles, 128 integer and 128 text equalities on two columns leave
two rule slots. Preserve NULL rows. A final alternative outside
the projection leaves the whole OR to the host. Keys, text lookups
and compiled rules still need independent bounds.

Compile the roots and nested AND terms into one vector. Grow it
only for emitted rules and request a trim after the conjunction.
Check the projection before copying a text literal. Keep an AND
inside an OR together as one alternative. In both profiles, a
range with 128 pruning-only terms and one comparison outside
the projection retains two slots. A separate join restriction
makes three. Check both edges, a second alternative and a NULL.
The host still applies residuals. Compiled storage still needs
bounds before budgeted helpers can run.

**2026-12-31 · Repeated integer keys.** After sorting and
deduplicating an OR group, request a trim of the retained lookup.
Eight or fewer distinct keys still become separate comparisons.
Test both sides of the threshold in one nested OR with 1,024
alternatives per column. Check the retained vector capacity,
reordered projection, NULLs and a late unprojected alternative
in both Rust profiles. This leaves compilation scratch and rule
funding open.

**2026-12-31 · Filter text on a funded helper.** Before compiling
the final Arrow filter, reserve local execution credit for the UTF-8
contents of projected text comparisons. Count the base, join and
admitted guarded roots. Include duplicates and the rest of an OR
even if an earlier alternative prevents compilation. Skip pruning-only
trees, integer hints and comparisons outside the projection. Refuse
overflow or insufficient credit before copying literals. Keep the
conservative debit through batch discard until cursor drop.

The Rust fixture uses repeated multibyte literals and a second
root. Check one byte short, exact credit, the surviving row and
release on drop or unwind. Unprojected and pruning-only text adds
no debit. This leaves rule slots, lookup tables, prepared metadata,
escaping fields and decoder storage open. Real budgeted helpers
still refuse before starting.

[pred-open]: ../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs

### Transfer the projected batch

After checking deletes, filters, index credit and conversion, the
[Parquet cursor][pred-open] gives the helper the original Arrow batch
when every physical column occurs exactly once in physical order and
the cursor has no augmented schema. This keeps the schema and column
vector, including the explicit row count for a zero-column batch.

Otherwise use Arrow projection. This keeps repeated and reordered
fields, omits private keys and gives the output its own schema even
when every augmented field is requested. The cursor drops its source
batch before an output wait. Selected arrays keep text and binary spans
valid. The next physical position uses the saved row count.

Both Rust profiles compare this operation with Arrow projection.
Only the PostgreSQL helper consumes it today. Its queue, grants and
funded buffer transfer retain their existing checks. The standalone
visible stream still compacts live rows. Escaping metadata and decoder
bounds remain open and real budgeted helpers stay disabled.

The cursor now appends absent columns directly to the decoder's
column vector. Grow it for missing slots and discard excess capacity
before building the augmented batch. For a full ordered projection
of that batch, transfer the vector too. Arrow still projects the
schema separately so that the output owns its field slots. A repeated,
partial or reordered projection still uses Arrow batch projection.

Tests compare the result to Arrow across a nested list, an evolved
file, spare and insufficient slots, and an oversized vector. They
check field metadata after cursor release. The shared cursor performs
augmentation. Only the PostgreSQL helper takes this projected vector.
These tests add no supported transport types or admission credit.

**2026-12-31 · Field lifetime after transfer.** Transfer a full
ordered projection in the Rust helper fixture. Keep the Arrow field
and slices of the detached array and live indices. Drop the output.
The schema can go away but either last slice keeps all 1,536 bytes
charged. Refuse another index reservation. Release the slice on a
different thread and spend the full credit again while the original
field name and field ID remain readable. The payload grant cannot
bound this separate field lifetime. Real budgeted helpers stay off.

**2026-12-31 · Private queue transfer.** After projection and
the existing funding checks, split the batch into its columns and
physical row count. Drop the queue's top-level schema reference
before enqueueing. Use plan names and the same conversion over
typed arrays on both paths. A worker view still borrows from its
original arrays. For funded copies, discard the old view and check
the caller's conversion allowance before rebuilding it. The live
index still selects the rows, including when there are no columns.

The field lifetime test above now takes the field alias *before*
transfer. Check that a schema without another owner dies at
transfer and the last independent slice still holds the grant.
This bounds neither preexisting aliases nor metadata held by the
arrays themselves, such as a timestamp's time zone or nested field
references. Funded output still refuses nested arrays. The public
Reader keeps its batch schema. Both real budgeted helper refusals
stay in force.

**2026-12-31 · Helper handle parity.** Compare two helper
handles with a serial cursor over deletes and across multiple
batches. Request no columns on one handle and a reordered
projection with a repeated score on the other. Compare file,
physical start, row count and live count through the tail.
Check the last live row, invalid column and past-end access.
These use the Rust FFI test fixture without a running backend.

**2026-12-31 · INT96 timestamp buffers.** Keep one scalar
decoder for both the ordinary Arrow builder and the funded
helper. On a funded helper, take execution credit before advancing
the INT96 column. Cover eight bytes per output value plus one
validity bit per row rounded up to bytes. Keep this conservative
charge even when the batch has no nulls. Attach the same permit
to the values and any validity buffer so either can outlive the
decoder. The decoder's input scratch has a separate debit.

The in-memory Rust test decodes nine timestamps with nulls
across a bitmap byte boundary. Refuse 73 bytes without advancing,
accept 74, then release the last slice of either buffer on another
thread. Reject an invalid time of day and recover the credit.
Check overflow and a retry across all-valid and all-null batches.
Other decoder internals, filter evaluation scratch and escaping
schema metadata still need bounds. Keep real budgeted helpers off.

**2026-12-31 · Two INT96 columns.** A refusal on the second
column ends the cursor even if the first column has advanced.
In a Rust fixture with two groups of five and seven rows, pull
nine rows and then three. Allow 147 bytes for the first pair
of timestamp outputs. Require the first column's credit back
before cursor teardown. Require no read of the second column,
index reservation or partial batch. From open onward compare
whole direct byte ranges and bytes consumed by stream reads
against each column interval. A read starting in the preceding
column can overlap the refused column. Both pull paths must repeat
the error without further reads after credit returns.

At 148 bytes, compare the resulting batches with the ordinary
builder. Check each column's debit through a retained slice and
the smaller debit for the three-row tail. Supply projection,
scratch, index and conversion credit separately. This test uses
a local cursor. Budgeted helper startup remains disabled.

### Decision evidence

Independently verify row bags or ordered results and SQL types. Include
many small files, a single large file, hot skew, disjoint ranges, repeated
joins and short LIMIT scans, at one and multiple concurrent sessions.
Report planning, first batch, decode, slot conversion, final SQL, throughput,
p50/p95/p99 of the concurrent-session distributions (per-arm timing samples
report median and range, [RULES §10](../RULES.md#10-cloud-and-runtime-evidence)), CPU, lock waits, peak unique memory, spill, duplicate requests,
validation, cache IPC bytes and cancellation latency. Hold equivalent
admission across runs and include saturation and failed cases.

Keep the current default unless the winning shape improves end-to-end
latency or fully allocated cost at equal resources with acceptable tails
and zero correctness failures. A faster partial count alone cannot justify
switching all scans. Keep distributed exchanges behind the independent
[01k gates](01k-execution-decision.md#decision-gates).

## Superseded

2026-12-30 · S4x and the read set counted each delete tuple because
each had its own indices. Since #784 the shared reader can group
tuples by column layout. Counting every tuple can now reject a
cursor with enough credit for the actual vectors.

2026-12-22 · The helper pool (S2) gave each worker a private share of the
queue and delivered files in inventory order. [S4c](#file-opens-and-outstanding-helper-requests-s4c) opened the next files
only after the caller had drained all the files of the previous request, at
most `lakehouse.file_open_concurrency` (default 1) at a time. The rule
came from the wish to match a serial scan row for row. It made helpers
nearly serial: a worker ahead of the caller fills its share and stops, so a
file of many more batches than the queue holds is decoded while nobody else
works, and at the default setting one file was open at a time. The
comparison this experiment exists for would have measured the queue rule
rather than threads against processes. A batch wider than its share also
failed a scan that succeeds serially. Delivery is now unordered.

2026-12-17 · Decision evidence asked for p50/p95/p99 without qualification. RULES §10 caps per-arm timing samples at three, which report median and range; percentiles apply to the concurrent-session distributions.
