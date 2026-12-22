# Instance-owned immutable Parquet ranges · 2026-12-13

## Transport decision · 2026-12-14

Keep direct process handles and the private PostgreSQL owner. The
[local controls](fixtures/lake-io-switch/README.md) motivate measuring
fairness and immutable extent leases. Apply the [06e experiments](06e-lake-io-transition.md#deployment-experiments)
only after independent generation checks. The existing IPC is private
and cannot serve external consumers.

## Decision and evidence

The [Anvai Lake I/O package boundary](06a-release-contract.md) keeps
cache policy under Reader. Artifact compatibility never implies byte sharing
between hosts. Do not use the private PostgreSQL socket or credential-derived
IDs as a public protocol.

[21 §6.5](../21-cache-performance-plan.md) introduced validated range reuse.
[23 §automatic policy](../23-reader-reuse.md#automatic-policy-2026-12-13)
limited it to one backend. A second session with identical mapping and
snapshot fetched all the data again. A Gather without participating leader
also started cold on each execution. A PostgreSQL backend exits after a
parallel assignment. A process-local singleton has the same limitation.
Retain authorization, cancellation, exact snapshot, delete membership
and a generation pin per open. Move ownership of retained immutable bytes
and replacement policy into one bounded cache per instance.

```text
  PostgreSQL leader / parallel workers        Embedded Rust hosts
    SQL grants + snapshot + local mapping    host grants + pinned plan
                  |                                    |
                  +---- authorized range lease --------+
                          |             |
                      provider       cache client
                    current grant       |
                                +-------+---------+
                                |                 |
                         private local IPC    cloned handle
                                |                 |
                                +--- ReaderCache -+
                                       |
                               hot LRU by file
                             eviction | ^ verified read
                                      v |
                            checksummed disk ranges
```

A PostgreSQL owner serves all databases in the instance. Partition by
database, effective mapping role, foreign server, user mapping, provider
authority, object, table UUID, snapshot and schema. Never transmit a
credential or share a lease. Export only eligible bucket information from
a static, unbound plan. Reconstruct a worker-local handle with its own
mapping before permitting a lease. Missing evidence takes the ordinary
read path. Keep bound, catalog-vended, different-bucket, delete, and local
reads outside this change. A cache candidate never grants access. Require
the same signed conditional response against the strong validator and exact
length as in §6.5 before lookup. Denial fails the read. Pin all later misses even
when the owner disappears. Every lookup includes the validated generation.
Treat unavailable storage or transport as a miss. A client cannot purge
another client's entries or adjust instance capacity.

Hosts own scheduling. A PostgreSQL background worker serializes policy
changes. The cache has no PostgreSQL dependencies and an embedded host
can own it directly. Only immutable completed ranges are admitted.
Do not run SQL callbacks on Rust helper threads. Budget CPU separately
from async range overlap. Future row-group tasks must preserve absolute
delete positions, avoid duplicate footer requests and count against the
same process and thread budget. SQL still owns joins and aggregation.

## Qualification

Use two live connections, fresh parallel workers with leader participation
disabled, revocation, changed generations, reduced memory, promotion after
spill, reset and an unavailable owner. Run the same pinned aggregate on
fork and stock. Check actual workers, result and provider bytes. A new
process must be able to publish a miss even if the leader never scans.
An early stop cannot seed a hit for holes. Keep IPC overhead and SF10
service claims separate from object-store traffic.

## Workload decision

Use one owner for installations with session turnover and frequently
repeated, immutable data. Size retained data for the projected working set.
For one long-running worker looping over a small hot data set, prefer
a direct Rust handle or the existing private PostgreSQL policy if local
IPC is material. Local files already benefit from the OS page cache.
Keep the active decoder, authorized storage handle, transport, metadata,
delete plan and in-flight batches outside the shared retained-data budget.

| Approach | Reuse after worker exits | Principal tradeoff |
|---|---|---|
| Private LRU or a process singleton | No | Avoids IPC. At 100 backends the former defaults permit 6.25 GiB of hot range storage and 400 GiB of cold files. These are ceilings, not reservations. |
| Replace SQL workers with threads | Only inside one backend | Decoding can run on host threads. It cannot move PostgreSQL executor callbacks there or eliminate duplication across sessions. |
| Read-only workers consuming a leader cache | Partial | With leader participation off, no participant would fill the cache. |
| Shared mutable map with mmap data | Yes, with process-safe synchronization | Can remove IPC copies. Requires leases on offsets, recovery from dead writers, prevention of reuse during reads and safe versioning for independent binaries. |
| One policy owner with local IPC | Yes | One budget and one eviction order. Costs a worker slot, local copies and queueing. Each backend may contribute a completed fill. |
| Fleet service | Across hosts | Adds network traffic, deployment dependencies and a new authorization boundary. Outside this experiment. |

The instance implementation starts one Linux PostgreSQL background worker
on first eligible execution. A named DSM segment coordinates election
and advertises the socket under the private server directory. A random
socket name and generation separate owners. The serving process alone
publishes completed ranges, promotes verified disk hits and evicts by
least recently used file. Hot accounting includes the existing 1 KiB
charge per file and extent. Its cold ranges live on the mounts below.
Payload space, allocator overhead, cold metadata, active reads and IPC
buffers are distinct costs.

A disconnected client loses its pending request. The socket uses a
nonblocking connect, 200 ms read/write timeouts, a 512-byte metadata cap
and an 8 MiB body cap. A miss leaves the provider precondition intact.
The owner never performs provider IO. A failed launch, unavailable slot or
zero instance memory leaves reads uncached at the shared tier. A session
cannot resize or purge another session's retained data. A later execution
can elect a replacement. Cold ranges survive owner exit within one
cluster. Only cache transport failures can fall back. A denied, short, changed or otherwise
invalid provider response still follows the reader error contract.

## Memory budget · 2026-12-15

The reader's memory is to be capped like Spark's: one hard total for its
tracked allocations, the ratios inside it as placement targets, and borrowing
between consumers. The review of 2026-12-15 approved measurement and an
opt-in prototype only; defaults, worker policy, metadata sharing and a shared
store pattern come back with the measurements. The contract the prototype
will implement:

* **Cap and coverage.** A cluster-local limit for tracked allocations only:
  the owner's resident entries (payload plus the 1 KiB charge per file and
  per range), its transfer buffers, its retired-but-unwritten spill bytes (a
  charge is released only after the bytes are actually free), and every
  backend's and worker's front-end grants. Decoder scratch, Arrow and FFI
  batches, the planner memo (count-bounded), executor memory, allocator
  retention, kernel and socket memory and the page cache stay outside it and
  are reported separately.
* **Invariant.** Each new grant keeps `owner charged + Σ outstanding grants`
  within the cap. Reload can lower the cap beneath existing grants, which
  remain booked as debt until released or reclaimed. Reserve before
  allocating. Credit moves with the allocation until its last reference
  drops or its I/O completes. A shared immutable allocation counts once,
  each private copy separately, and both sides of a copied response are reserved.
* **Identity and reclaim.** A backend generation is its PID plus its backend
  start time under an owner epoch. A grant is released when the backend
  confirms reclamation or when the owner confirms that exact generation is
  gone. A timer only requests reconciliation; it never resets a credit. The
  grant table lives in the owner's DSM segment as the authoritative shared
  state. A replacement owner validates and rebuilds the book before accepting
  requests. It keeps live and unknown grants charged to their original
  generations and reclaims only those whose exact holders are confirmed gone.
* **Pressure.** An execution reserve that retention may never take keeps room
  for a bounded read window and a drain path. Optional retention gives up
  its allocation on refusal. A read that cannot fund its execution demand
  fails with SQLSTATE 53400, `lakehouse memory budget exhausted`.
* **Reloads and sources.** A limit applies live as a target: below live
  charges it blocks growth and starts reclamation, and the status shows use,
  the applied limit and debt. A setting is requested by
  PostgreSQL's own source semantics, never by whether an assign hook ran, and
  the common ceiling applies to requested and derived envelopes alike.

**Admission ledger prototype.** The Rust ledger serializes transitions in
one accounting state. It reserves tracked bytes before use and treats
retention and execution as distinct classes. Execution can use free
retention capacity, and retention stays below the limit less the execution
reserve. A limit reduction keeps outstanding credit booked and exposes any
debt. The ledger bounds its records with a separate slot limit and leaves one
slot available for execution when retention fills its share.

Reservation IDs stay unique within the ledger across owner epochs. A release
acknowledgement names its holder and reservation. Replaying a completed
acknowledgement leaves accounting unchanged. Confirmed exit frees only the
reservations of the specified PID and start time. A restored owner starts
the new epoch with each committed reservation already counted toward its
current limits.

**Host integration of the ledger.** The ledger's state lives in a named DSM
segment, `lakehouse memory admission v1`: a 128-byte header (epoch, the
identifier sequence, the commit sequence, the limits, the owner's
generation) and slot-bounded 64-byte records (1024), every 8-byte field
aligned. A record keeps a committed image and a separate pending image
whose sequence word is written last; a transition writes its pending image
and publishes it by advancing the header's commit sequence — one 8-byte
store, the commit point — so it is published before its reply. A pending
image at or below the header is the record's effective state; one above it
was interrupted: a grant that never committed is not a grant, and a release
that never committed leaves its grant booked for the backend's retry. Attach
folds every published pending image into the committed one and clears the
rest before any new transition can advance the header, so no later commit
resurrects an interrupted one. Identifiers never repeat across owner epochs.
Ordinary reservations leave the last record to the drain. Optional
retention also leaves one sixteenth of the records, rounded down and
bounded to 1–32 where capacity permits, for ordinary execution. Release
transitions update the existing record. An unreadable book fences new
admission until a restart. The owner keeps indexes over the committed
records — generation and replay key to reservation, reservation to record,
a free list — rebuilt on attach and updated at each commit. The in-process
probe exercises grant/release throughput at empty and near-full occupancy.

A successor owner restores the book under a new epoch before publishing its
socket. Restored reservations immediately count against both the byte and
record limits. Idle backends and live or unreadable generations keep their
recorded credit, so new scans can use the remaining capacity even if an
idle session never reconnects. The previous owner's credit settles only
once the generation recorded on each grant is confirmed gone. Later owner
elections preserve that identity. The owner observes booked generations on
attach and every 30 seconds from `/proc`: no such process, or a process
started at another time, is gone. An interrupted attach repeats the same
reconstruction before serving requests.

The owner takes a client's identity from the socket's peer credentials and
reads its start time itself: nothing on the wire names a holder. A `Reserve`
carries the owner's epoch as the client last observed it and a replay key; a
retry after a lost reply returns the first reservation and books nothing
twice, and a retry of another class or size is a mismatch, never granted.
New backend execution and retention requests draw replay keys from one
checked sequence across the process. The owner identifies a backend by
process generation, so equal allocations on different threads must have
different keys. Exhaustion refuses new requests without wrapping. Retries
keep the original key.
Every answer is explicit: a grant, a completed refusal, a retry the client
repeats under the current epoch (a stale epoch or a fenced table), or a
receipt that can never succeed (another holder's). The
client keeps a reserve's key and shape across ambiguous answers, refreshes
its epoch by registering, and retries under the new epoch. At most one
abandoned request per backend is unresolved. Before issuing another key,
the client resolves the earlier request and returns credit for any grant
its caller never used. A `Release` names the holder and the reservation;
a replayed receipt is completed; one the owner has not completed stays
pending and is sent to the current owner until one does. Ledger transport is
not gated by the reuse policy, so settlement flows wherever reuse is not
permitted.

Backends keep the owner's address for the budget beyond one scan's
configuration, refreshed at session preparation and, after a missed socket
reply, from the currently published address. A paused cursor can therefore
settle credit with the successor at close without opening a new scan.
If the owner is absent when a cursor closes, normal executor cleanup asks
PostgreSQL to start a successor and flushes outstanding receipts to it.
An unavailable worker slot leaves the credit booked until a later
acknowledgement or confirmed exit.
The server's enable flag is independent of the reuse path and its cache
capacity. Enabled, a cache with no owner to ask declines retention — it never
falls back to its own cap — and so does a fenced table. A request asks for
exactly what the allocation needs, in its own class; a grant covers the
whole entry; retention never draws on execution credit. The block cache, the
metadata store and the private range pool ask before they retain and release
when the entry dies: a private range pool's request is the pool's exact plan
(the uncovered extents and a new file's record), a publish refused on any
ground returns its receipt at once, a spill pending in the pool carries the
same receipt to its retry. The insert rechecks the charge under the pool
lock. When coverage changes or the source file itself is evicted, the
retry retains only if the original receipt still funds the full new cost.
A retired file's credit stays through its spill. The metadata store's credit lives on the shared payload: a reader
holding the bytes after the entry's eviction or replacement keeps its credit
until the last holder lets go. The owner funds its own allocations through
its ledger: the body a publish carries (execution), the extents it retains
for the pool's exact plan (retention, carried by the file), the copy either
lookup shape hands out (execution, released once written; a cold hit's
promotion is funded as the owner's own retention or skipped). When the
ledger refuses a request that can fit after eviction, or a lower limit
creates debt, the owner reclaims eligible resident data oldest first.
Mandatory execution can also reclaim an owner file when record slots are
exhausted. This returns the file's range receipts before the retry.

**The read window.** With the budget enabled, a projected open acquires
a 256 KiB execution window before reading a Parquet body, including the
footer. Demand reads claim bytes from this window before allocating. A
request that needs additional credit gets an exact grant. Each response
carries its claim through the final byte slice, including the backend copy
of an owner reply. Sequential page-header reads use bounded chunks. The
budgeted path holds off speculative footer, multi-range and row-group
prefetch. Only the complete projection below can coalesce under admission.
The enabled path also skips remote Bloom-filter pruning. Metadata statistics
continue to prune groups without allocating a remote Bloom-filter payload.
With accounting disabled the adaptive reader uses its existing policy.

**Reusing funded header bytes (M2).** Within one projected file open,
the last sequential page-header read can supply the prefix of the next
exact page-body request. Keep one reference to that already funded buffer,
at most 8 KiB. Recheck the projected chunk boundary on every refill.
Outside a projected chunk, serve only the requested bytes in bounded
pieces without retaining a prefix. Take the reference out of
the slot before the next read. Never share it across opens. Check for
interrupts and prior storage failure before reuse. A miss, an interior
overlap or an unrelated next request discards the reference.

The contiguous destination must fit in the open's remaining execution
window, including the normal tier-byte allowance. Copy the prefix and
release its reference. A stream still holding the source keeps its
original debit. If a suffix remains, fund its temporary response separately
before issuing the range request. The destination owns its debit through
the final slice. When the destination cannot fit or the temporary request
cannot be funded, drop the optional assembly and use the original exact
read. Once a suffix request is issued, propagate failure without retrying
the whole body. Count the known overlap as reused on successful assembly
or reread on a successful full request. Failed requests contribute neither.

**Continued files (M2).** With admission enabled, a projected open has
one slot for the demand header above or one complete projected range.
Only an interruptible scan that has continued to another file can grow
that slot. Require a growth mode that accepts the projection width, one
row group, no row filter (pruning alone is allowed), no deletes, no loaded
page index and no index page offsets. The initial file, even in bulk mode,
uses demand reads.

Plan one validated projected chunk or, with `read_coalescing=on`, one
gapless run covering **all** projected chunks. A partial run could keep
a decoder slice alive while another column needs execution credit. It
could also lose unread pages as the decoder alternates between columns.
The complete range must exceed 8 KiB and fit, with its tier byte, in the
smaller of the mode's per-slot allowance and 256 KiB.

Only the first request after planning can trigger the fill. Require
sequential demand at the beginning of the range and obtain a separate
retention grant before I/O. Refusal or an ineligible first request leaves
the original demand path in place for that open. A failed fetch ends the
read without an exact retry. Serve contained requests by slicing the
payload. On a miss, remove the range and apply the same overlap and
fallback rules as for a header. The final slice keeps the full charge
after the open ends. Stopping early in a later file can leave bytes
unread. Retention competes with other cached data under a tight cap.

Size the execution reserve for concurrent projected opens, including
paused cursors. A percentage can protect fewer bytes than one minimum
window. In a two-cursor check with caches off, a 640 KiB cap and the
default 25% reserve, the first cursor held 262,144 execution bytes and
240,347 retention bytes. The second could not obtain its 256 KiB minimum
and returned `53400`. Both opened with growth off or with an 832 KiB cap
on this input. Larger pages and more readers can need more credit.
Compare `read_window_growth=off` under pressure when concurrent opens
or transferred bytes take priority over request count.

An eager open obtains its exact length from the declared file size or a
stat, reserves the whole payload before the body read, and rejects a
response whose size differs. Session preparation sets up admission before
eager delete-file reads. Copy-on-write and file replacement use the same
projected demand window. Projected and eager reads return SQLSTATE
`53400` (`configuration_limit_exceeded`) when the enabled ledger cannot
fund the requested minimum or exact buffer. Interrupt checks preserve
`57014` for cancellation. A count served from metadata needs no data
window. Every parallel participant acquires execution credit for its own
opens.

**Allocation sites.** Every tracked allocation, where credit is taken and
where it is returned; the sites outside the cap are named with their bound.

| Site | Where credit is taken | Class | Where it is returned |
|---|---|---|---|
| Block-cache entry (`cache.rs`, `fill`) | before the entry is allocated, outside the cache lock | retention | handle end, eviction, a capacity change, a clear — the entry carries the reservation |
| Metadata-store entry (`store.rs`, `insert`) | before the entry is kept | retention | on the shared payload (`Funded`): the last holder's drop, after replacement, eviction, discard or unqualification |
| Private range pool (`owner.rs`, `publish`) | the pool's exact plan — uncovered extents and a new file's record — before the insert | retention | carried by the file: discard, a capacity change, a purge, a clear; a retired file after its spill; a refused publish at once |
| Owner: publish body in transit (`instance.rs`, `serve`) | before acknowledging the header; a refused sender stops before uploading the payload | execution | once the publish body is dropped, including on error |
| Owner: retained extents (`publish_funded`) | the pool's exact plan | retention | carried by the file; files the fill evicts at once (`settle_dead`) |
| Owner: the copy a lookup hands out (both shapes) | before the copy is made | execution | after the copy is dropped, including on write failure |
| Owner: a cold hit's promotion (`promote`) | the pool's exact plan | retention | carried by the file |
| Owner: a refusal or a lower limit (`reclaim`) | — | — | resident data reclaimed oldest first; its credit returned before the refusal stands |
| Continued projected range (`memory::read::retain_projection`) | before the range request, payload plus one tier byte | retention | final slot or decoder reference, including on early close, or immediately on read error |
| Projected footer and demand buffers (`memory::read::ReadBudget`) | before the first data-body read; per-buffer debit from the open window or exact additional grant | execution | the last shared slice drops its debit; the window grant returns once the open and its outstanding slices are gone |
| Eager Parquet payload | exact declared or stat length before the body read, checked against the response | execution | last shared slice |
| Decoder scratch, Arrow/FFI batches, planner memo, transient metadata parsing, SDK transport chunks, executor memory, allocator retention, socket and kernel memory, page cache | outside the cap | — | reported separately by the harness (cgroup, PSS) |
| Cold checksum verification, including mount readoption | fixed 16 KiB stack scratch per synchronous verification | — | checksum completion |

Every participant of a parallel scan holds its own front-end state, so each
worker's opens take their own permits.

The settings are one cluster configuration authority, never session
settings. `lakehouse.memory_budget` (off) enables the budget and is a
restart when the module is preloaded — the owner attaches its table at
start under its generation — and fixed at load otherwise. With the budget
on, `lakehouse.memory_total` (bytes) and `lakehouse.memory_execution_reserve`
(0.25) are reload targets the owner applies from its own resolved
configuration: existing credit stays booked and a lower limit shows as debt
until it drains, and a cap of zero is a live state that admits nothing, not a
regime change (a check hook cannot tell a file reload from the start-up
read, so no transition rule rests on one). The
owner's status document carries the ledger under `memory` (epoch, recovering,
records, slots, funded bytes by class, the limits, debt, the holders with
their generations, refusals), which `lakehouse.cache_memory_stats()` reports
under `owner`.

**Instrumentation (first slice).** Every cache counts, per process, its
`charged` bytes and entries now; the cumulative `copied` (private copies made
for a caller: a cached block, or stored metadata by a validated read),
`served` (bytes handed out of a shared buffer before any copy — a resident
range, a metadata candidate lookup) and `served_disk` (the same from the
cold tier; the two are disjoint by tier), `evicted` (dropped to stay under a
capacity), `released` (dropped for any other reason: a handle's scope, a
replacement, a discard, an unqualification, a reset or a capacity change —
the private pool's administrator purge after a persistent HTTP error among
them), `rejected` (never taken because they could not fit) and `pending`
(retired, not yet free); the metadata store also samples `held` (bytes of
entries weighted by their outside references: resident sharing only). Every
key is `<name>_bytes` in the document. `lakehouse.cache_memory_stats()`
(extension 1.48, fork only; EXECUTE revoked from PUBLIC, granted explicitly)
returns them as one jsonb document for the calling backend — a connection
that has not scanned reads zero everywhere, and `private_spool.budget` is
the backend's `disk_cache_max_bytes` — while the owner's counters travel
through a `Status` operation on the owner's socket: `cache_memory_stats()`
reports them under `owner` (null when no owner is published), with the cold
tier's budget and charged bytes. The owner's `pending` is a between-request
sample: it serves one request at a time, and a publish sets and clears the
figure within its own request, so a status poll never sees a spill in flight
— it shows what a finished request left unwritten. The private pool's own
disk service is `private_ranges.served_disk_bytes`, and the `--validated`
probe asserts it against what the backend reports delivering from its disk
tier. One `MemoryStats` type feeds the diagnostic surface. The admission
ledger accounts for reservations issued before allocations.

The measurement harness, `scripts/perf/memory_budget/`, runs a workload
against a private preloaded cluster inside a `systemd-run --user --scope`
cgroup and records what the kernel saw (`memory.current`, `memory.peak`,
`memory.stat`, `memory.events`, CPU), PSS by process role (postmaster,
owner, background processes, backends, workers) on a slow pass kept apart
from timing runs, and the workload's complete output beside the receipt. A
run directory is claimed by its creation: a launch that finds it held is
refused before anything starts, and one that loses the claim never stops the
winner's server or removes its directory. The cluster is stopped and
confirmed gone (`pg_ctl status` says no server) before its directory is
removed, a failed workload keeps its exit code, and a failed `initdb` keeps
its own words. `LH_MEMORY_BUDGET_PORT` moves the port on a shared machine.
`test_memory_budget.py` pins these paths. Receipts live under
[`fixtures/memory-budget`](fixtures/memory-budget/README.md). The first
([`--managed` probe](fixtures/memory-budget/probe-managed.json), 2026-12-15)
already shows the duplication the review described: each statement's handle
brings the same 4,437 bytes of metadata into the block cache under its own
scope and releases them at handle end, while the metadata store holds those
bytes for the backend's life and serves them on every later scan.

### Matched serial scans (M2 first experiment)

Compare admission off and on in separate M0 clusters. Hold the build,
snapshot, cache policy, owner resident limit (16 MiB) and requested tracked
budget (64 MiB) fixed. Only the enabled arm enforces the tracked budget.
Give each PostgreSQL scope four CPUs of quota, 1 GiB of memory and no
swap. Verify the kernel settings and the backend membership. The driver
and loopback origin run outside that scope. Alternate the order of the
two arms by repetition at each client count.

A wave releases one serial scan per connection from a barrier. Start
with the first scans after fixture setup, repeat on the same sessions,
replace every connection and scan again, then issue a short query on each
new session. Check the aggregate against the generated sequence, and
the unordered LIMIT row against the score range and its file's label.
Require a denied warm read after revocation and a correct retry after
restoration. Reject incomplete cells, wrong answers, mode or limit
mismatches, cgroup OOM events, changes to the build or corpus and failed
teardown, including a failed removal after the server stops. Preserve
completed waves, cache samples and elapsed launch times on a later control
failure. Publish a summary only for a complete run.

Report the whole launch separately from per-wave wall time, cluster CPU,
storage request counters and response bytes. Sum private metadata counters across
the measured connections. Each call also reads the owner. Report only the
last owner reading per snapshot. The
cgroup peak spans setup through the last sample before shutdown. A sampled
ledger cannot establish credit conservation between samples. For commands,
scope and evidence see the [memory receipts](fixtures/memory-budget/README.md).
Policy decisions still require repeated quiet runs under the rig lock,
owner service measurements, varied sharing, pressure and process models.

## Disk tier on mounts · 2026-12-15

The owner's cold ranges move from one anonymous file with a byte budget to
configured directories. The rules are the owner's (2026-12-15).

* **Default.** With `lakehouse.instance_cache_dirs` empty, one mount at
  `$TMPDIR/lakehouse-cache` (`/tmp` without `TMPDIR`). Its limit is a
  ceiling: a tenth of a mount under 4 GiB, otherwise the larger of 4 GiB
  and a tenth, never above 32 GiB. A 20–40 GiB root gets 4 GiB, a 100 GiB
  root 10 GiB and a 1 TiB root 32 GiB.
* **More mounts.** Entries `dir[:limit]` separated by commas. A limit is a
  size with a binary unit or a percentage of the mount; an entry without
  one takes the whole volume. `none` disables the tier while shared memory
  caching stays on. A relative path, a duplicate, a third field and a
  directory at or below the data directory are rejected by the setting's
  check hook, which uses the owner's parser. At each parse, resolve the
  longest existing prefix of each path, including the data directory.
  Follow ancestor links and apply `..` in filesystem order. Preserve
  missing names for comparison and duplicate detection. Reject a path
  if `..` follows a missing component, an ancestor cannot resolve or
  the cache directory itself is a link. The owner still checks the final
  component at adoption and creates only that component.
  If the automatic path fails these checks, startup continues with
  shared memory caching and a warning that the disk tier is off.
  The setting is superuser-set when the module is
  preloaded and applies in the worker on
  reload: `ALTER SYSTEM` and `pg_reload_conf()` add or remove a volume
  without a restart. Without a preload it is fixed at load, like the
  resident budget.
* **Placement.** New spans go to the object's own mount when it has room,
  otherwise to the healthy mount with the largest free share of its limit,
  ties in round-robin order. A span never splits across mounts, so removing
  a volume loses only the segments it held. A removed entry drops its
  entries at once. The worker unlinks files by exact name in batches of
  1,000, relative to an open directory after checking its filesystem and
  ownership marker. Temporary lookup or removal errors defer cleanup.
  Relisting the directory cancels its remaining cleanup. The worker removes an empty
  cluster subdirectory and preserves the marker when unrelated files remain.
  `none` retires all mounts and keeps the shared memory tier.
* **Ceilings and the floor.** `used + incoming` may not pass a mount's
  limit, counting the header a new segment file carries; a charge that
  alone passes the limit is refused before anything is evicted, and
  otherwise the least recently used segment on that mount goes first,
  never a segment of the object being written. The cache never takes the
  last 1 GiB of a mount. Admission counts new headers and payload against
  that floor. An eviction releases its charge only after the file is unlinked
  or found absent. A write that would cross the floor is refused, the mount
  reports "no room" and caching pauses there until space
  returns. When another consumer takes the space, the worker evicts least
  recently used segments on that mount until the floor is back (checked on
  every write and once a second). A refused write is a warning, never an
  error to the read: the range is simply not cached.
* **Files.** One segment per object and mount, `lh-<id>-<n>.seg` under
  `<dir>/<system identifier>/`, chained to the next `<n>` every 256 spans.
  A 256-byte preamble holds the id, length and validator; a slot table
  follows, and each span's slot is written after its payload. There is no
  fsync: a torn payload tail is cut at the next start, the last slot of
  each file is verified there. The current segment format verifies SHA-256
  over the object's identity, validator, length, logical range and payload.
  Older cache files are discarded and rebuilt from provider reads. A hash
  mismatch or a missing file drops that object's entries. Another read
  error pauses the mount until it returns. A new segment chains past the
  object's highest chain, and equal chain numbers recovered on different
  mounts keep separate entries. The resident index holds at most 262,144
  spans during recovery and ordinary use, with least recently used segments
  evicted first.
* **Ownership.** The cluster subdirectory belongs to the cache through its
  `.owner` marker. A non-empty directory without the marker, a marker from
  another cluster, a symbolic link, a directory owned by another user than
  the data directory, or a base inside the data directory is refused with a
  log line and nothing in it is touched. Directories are created mode 0700
  and files 0600. Two clusters on one host never share files, through
  their system identifiers; a physical standby shares its primary's
  identifier, so a standby on the same host sets its own
  `lakehouse.instance_cache_dirs`.
* **Start and recovery.** On start the worker indexes every segment of each
  mount, oldest modification first, and cuts a torn tail; warm data
  therefore survives a restart or a replacement owner within one cluster,
  subject to the configured mount limit and span budget. A backend can stop
  waiting after two seconds while an elected owner continues rebuilding.
  A returning mount replaces its stale index from disk. Recovered files of
  an older generation do not displace a live generation on another mount.
  Each mount's filesystem id is
  recorded: a changed or unavailable filesystem drops its entries at once
  and backs off (30 s, doubling to 10 min) until the original id returns
  and the files are indexed again. A memory-backed directory (tmpfs) is
  disabled with a log line naming the setting; under systemd's
  `PrivateTmp`, or wherever `/tmp` is memory-backed, the unconfigured
  default therefore stays off until a disk directory is configured. A
  deleted directory is recreated empty when a write next reaches it after
  its backoff.
* **Warnings.** Rust queues short messages, rate limited per mount and
  kind; the worker drains them to the server log as
  `lakehouse instance cache:` lines. One line per mount at adoption states
  path, limit and origin.
* **Unchanged.** The private per-backend policy keeps its anonymous spool
  and `disk_cache_max_bytes`, including the 32,768-span ceiling. The shared
  tier still requires `disk_cache_max_bytes > 0` and
  `cross_execution_cache > 0`: zero on either selects private memory only
  for that backend.

The `--mounts` control of
[`instance_cache_probe.py`](../../../scripts/perf/instance_cache_probe.py)
checks each transition on a preloaded fork; see the
[receipt](fixtures/instance-cache/README.md#configured-mounts--2026-12-15).
Rust tests cover the rule, the grammar, placement, eviction, the floor,
recovery, ownership, a changed filesystem and removal
(`cargo test --locked -p pgdatalake-core --lib reuse::ranges::segments`).

Deferred: a background writer with a per-mount write rate (a slow volume
stalls other clients up to the 200 ms timeout; they fall back to the
provider), and a status function with per-mount counters.

## Proposed bound PostgreSQL domain · 2026-12-13

The isolation below describes the shipped policy. [Scoped admission](../23-reader-reuse.md#scoped-range-admission)
proposes a distinct domain within the same budget. Reuse the owner and
promotion checks. Never translate an exact pin into an unbound static
grant. The owner receives only the versioned opaque identity and verified
generation information. The host retains authorization and expiry checks.

## Host contracts

* Both PostgreSQL packages share eligible unbound static S3 objects across
  statements and sessions. A managed table and a foreign table can share
  published bytes under the same identity. Keep unpublished staged rows,
  tombstones and per-cut decisions private. Bound SQL profiles, including
  the commercial pinned route, retain their existing isolation.
* For Rust recorded direct S3 and REST/S3 catalog reads, create a
  `ReaderCache::new(memory_bytes, disk_bytes)` per host authorization
  domain. Clone it across threads through
  `RunReadOptions::with_reader_cache(&cache)`. In Python pass
  `reader_cache=cache` to `scan_glue`. Recheck the host assignment,
  enrollment, root, generation, manifest witness, grant and provider
  identity on every open. Even an enclosing SQL statement must not supply
  a previous recorded open's lease. Keep the per-batch grant check.
  Never put delete or metadata reads in this cache. The recorded path
  declines speculative opens that would skip the data lease.
* A ProximaDB adapter can pass the same Rust handle to its blocking
  scan threads. A private adapter trial is separate from changing that
  repository's dependency pin. No Python process shares a PostgreSQL
  socket. Reuse across independent embedded processes needs another
  authorized host adapter.

## Choosing the validation range

Use one byte by default. A host that measures a penalty for very small
responses can request a 2 KiB prefix on an already eligible data object
larger than 2 KiB. Smaller files and exactly 2 KiB files retain the one-byte
request. Keep the same signed GET with `If-Match`, complete-body check,
exact returned range, expected total length and strong validator. Discard
the probe body. It never supplies query data, a cache fill or authority
for a different handle. Reject incorrect responses and denied reads.
The cold path still fetches only the requested range.

Require a single complete 206 for the wider proof. The S3 SDK can resume
ordinary range reads after an interrupted body, exposing only the first
response's metadata. A resumed tail cannot establish this proof. Reject
the attempted continuation at the HTTP connector before sending the
second GET. A transient failure such as a 503 before the first 206 can
still retry the original request. Preserve ordinary payload retries.

| Host | Explicit selection |
| --- | --- |
| PostgreSQL FDW or eligible managed read | An administrator sets `lakehouse.range_validation_prefix = on`. Workers receive the same setting. |
| Rust or the ProximaDB operator | Construct one `ReaderCache::new_with_probe(memory, disk, ValidationProbe::Prefix2KiB)` per authorized domain. |
| Python Glue reader | Pass `range_validation_prefix=True` when constructing `ReaderCache`. |

Bind the choice when a file lease is created. A reset affects new leases.
It never releases a generation pin or changes a paused scan's retained
authority. Owner identity, eviction, disk promotion and per-batch grant
checks remain independent of the request length. The instance owner
never chooses a wider range on a client's behalf. Keep the metadata
validator and the proposed scoped PostgreSQL protocol unchanged.

### Measurement and decision

A signed Garage diagnostic over a local SSH forward on 2026-12-13 used
48 distinct SF100 Parquet objects, one successful conditional GET for
each of 12 sizes per object and balanced request positions. Each 206
matched the pinned size, ETag and corresponding prefix of the longest
response. No retries. These are end-to-end client observations on that
connection, with no claim about direct cloud latency.

The [576 observations](fixtures/instance-cache/validation-range.csv)
record elapsed microseconds through body consumption, in dispatch order.
Each sample represents a different file. Each size occurs four times in
each position. Group by requested bytes, use the median and nearest-rank
p95 (46th of 48), and compare to the same sample's one-byte time.
The diagnostic used Python 3.12.2 and boto3/botocore 1.41.5, independently
of the reader, against Garage v1.1.0 (`dxflrs/garage:v1.1.0`, image ID
`sha256:fdb8272fcbe643eef830ee17874d5d4ed623a86501f1acbac8012583113b1c26`).
The measured container started at 05:19 UTC, before the 23:22 UTC trial.
The diagnostic script SHA-256 was
`349d03260c4c73a2a5e864616e204bc06e1e451b0afcbc12d7fd6c5bcf366c40`.

| Requested bytes | Median ms | p95 ms | Faster than one byte on the same object |
| ---: | ---: | ---: | ---: |
| 1 | 43.97 | 44.19 | — |
| 1440 | 44.01 | 44.59 | 25/48 |
| 1536 | 10.96 | 27.11 | 48/48 |
| 2048 | 10.81 | 29.09 | 48/48 |
| 4096 | 11.01 | 26.58 | 48/48 |

Choose 2 KiB as a bounded option above the observed transition. Each
eligible validation transfers 2047 extra bytes and still costs one
request. For 1,099 large files that adds 2,249,653 bytes per complete
warm pass. Check tail latency, bytes, cost and provider logs on the
target connection before opting in. Never apply this measurement to
the enrolled managed SF100 results. Those reads bypass this cache.

The parallel and serial fixture in
[`instance_cache_probe.py`](../../../scripts/perf/instance_cache_probe.py)
checks 12 warm files, 24,576 probe bytes when enabled and 12 after
rollback. It keeps logical demand constant. Subtract the actual proof
bytes from origin traffic when calculating logical range demand.
The sweep and parallel fixture record the effective setting so that
database defaults remain visible even when the arm issues no `SET`.

Separate exploratory controls on the same Garage fixture used a 64 MiB
range budget and metadata reuse off. Each configuration ran a fill and
one warm aggregate on the same 111 large files. Each warm scan made 111
data GETs, with 111 response bytes by default and 227,328 with the option.
Stock PG19 FDW took 8.528 and 8.063 s respectively. Ordinary attached
copy-on-write on the PostgreSQL 20 fork took 10.427 and 6.514 s.
Both used the pre-rebase candidate on the #324 base, with Git tree
`16b38cbe94c21c4a7224061ac53de384dbe9e8b6` for `src/backend/access/lakehouse`.
These single pairs establish the byte tradeoff. Catalog work and
transport variation limit what we can infer about SQL latency.

## Scale and limits

See the [controlled measurements](fixtures/instance-cache/README.md).
Four clients accessing an already populated instance avoided four copies
of the remote data on their first scans. Already-warm private backends
made the same validation requests and sometimes completed faster.
Do not extrapolate these timings to remote service. Under a simultaneous
cold start multiple clients can fetch overlapping data before the first
publish. The opt-in experiment below addresses identical data reads in a
shared Rust owner. Before extending the socket data path, measure owner
CPU, queue delay and copy bytes under increasing concurrency on the target
deployment.

### Overlapping verified Parquet ranges

ProximaDB [#2691](https://github.com/anvai-labs/proximaDB/pull/2691)
measured 429 GETs at SF1 and 4,359 at SF10 for two identical overlapping
ticket aggregates on the final integration. Both clients fetched manifests.
Those totals alone cannot identify duplicate byte intervals. A separate
synthetic origin with a 4 ms response delay observed 1,540 exact overlapping
repeats at SF10. With TCP_NODELAY it observed 1,939. Both exclude metadata,
each file's first interval and small prefix probes. These service spans
depend on transport timing. Measure actual GETs again after enabling the
policy. Do not use those repeats as a forecast of billable savings.

Create one `ReaderCache::new_with_coalescing(memory, disk, probe)` per
authorized reuse domain and clone it into independent recorded reads.
Only leases with required data validators participate. Existing constructors,
PostgreSQL private and socket-backed clients, unverified bindings and
inventory requests retain their behavior. A zero memory budget disables
this path. The option is independent of read window growth.

```mermaid
flowchart TD
    A[Authorize handle and check its pinned object] --> B{Subsequent range hit?}
    B -->|yes| H[Deliver under the caller's live checks]
    B -->|no| C{Exact reservation}
    C -->|active and within budget| D[Wait once until close or deadline]
    D --> E[Check cancellation and repeat cache lookup]
    C -->|new, expired or saturated| E
    E -->|hit| H
    E -->|miss| F[Caller issues its own conditional GET]
    F -->|valid| G[Offer bytes to existing cache]
    G --> H
    F -->|error| X[Fail that caller]
```

Each handle makes its own first conditional data request or validator
probe. No waiting on this first decision. On later misses, use the existing
domain and object identity digest (including table, snapshot and schema),
file length, strong tag, offset and size. Never widen, merge adjacent
ranges or coordinate across owners. Keep a bounded ordered map under
the owner lock. Release the lock before provider work and asynchronous
waiting. Only the existing cache stores data. A reservation owns a
notification and a demand charge. It carries no payload, credential,
grant, error result or SQL identity.

Bound each owner to 64 active ranges, 16 concurrent waiters per range,
and at most the smaller of 32 MiB and the memory capacity in reserved
range lengths. Bypass a range that cannot fit with the two minimum cache
overheads. These are experimental limits on coordination. Reader stream,
retained batch and cache budgets apply separately. Saturation takes the
ordinary read path.

Choose the clock once per reservation from the immutable file length
and the owner's memory ceiling. Do not count disk capacity or assume a
projection size. A cache smaller than one file can lose the ranges that
a faster reader publishes before the slower reader catches up.

* If the file and the minimum file and range charges fit, give the producer
  one monotonic deadline 250 ms from reservation. A caller arriving at age
  200 ms has at most 50 ms left. At or after expiry bypass the wait. No
  arrival, timeout, cancellation or replacement can renew this deadline.
* Otherwise keep the independent 250 ms budget for each admitted waiter.
  A late reader may still join a slow producer. Neither policy waits twice.
  Queueing between subscription and the first poll counts against the budget.

This is a conservative eligibility check. Passing it does not reserve space
or guarantee retention under fragmentation or concurrent load. Only the
producer releases the reservation. Charge a stalled producer against both
limits until it returns or drops. Unrelated keys keep independent clocks.

On wakeup or bypass, recheck cancellation and look up the pinned bytes
again. A new leader repeats the lookup to cover a publication racing its
reservation. On a miss, each caller issues its own conditional request.
The deadline bounds coordination only. Scheduler delay and physical I/O
can take longer. A late caller can issue a redundant GET if the original
request finishes shortly afterwards. Waiters may also fall back together.
Keep sharing opt-in and measure requests and tail latency separately.

A leader drops its reservation after offering a complete validated reply,
on error or when the future is dropped. This wakes subscribers and returns
the demand charge. Dropping a waiter frees its place independently. Keep
each physical request on its issuing meter. Count a successful cache
delivery on the consuming handle. A cancelled request can still reach
the origin. Do not infer a charge from notifications or logical reads.

Run `cargo test --locked -p pgdatalake-core --lib reuse::ranges::` from the
core workspace. Check two independently validated handles, one cold
subsequent GET, owner and generation separation, cancellation, producer
loss, bad responses, timeout, capacity recovery and opt-out. Use paused
time to cover late polls, 16 staggered waiters, slot replacement, exact
expiry, a full demand budget and both sides of the file-size boundary.
Check the fallback range and validator against a local origin. Before any
default change, compare fresh paired clients on the same published
snapshot with identical cache sizes, grant checks, physical group counts
and answers. Also test skewed demand, stalled leaders and mixed tenants.

Run `cargo test --locked -p pgdatalake-core --lib recorded_sessions::`
for the recorded REST and direct S3 controls. Two distinct signing identities
must each fetch the complete cold data intervals and charge their own meters.
Each warm open still probes both files. When opens share a storage identity,
recheck each grant independently. A terminal refusal frees its stream slot
even while the caller holds an Arrow column and its retention charge.
Check a fresh retry with the other stream still open. Under an undersized
range budget, require conditional reads and cancellation local to one open.
These checks exercise the reader with synthetic storage identities. Tenant
authentication, task attribution and fairness under sustained load need
separate host evidence.

#### Measuring verified waits per opening

Call `let (view, meter) = owner.with_wait_meter()` once per opening. Pass
the view to the recorded reader and clone it only across tasks belonging
to that opening. Keep the meter next to the opening's private request
meter. A second call creates independent counters, even on an existing
view. All views share the same payload budget and reservation table.
The meter holds only aggregate counts and time. Never use it for access,
cache identity or billing. It cannot enable sharing or skip validation.
The unmetered owner allocates no counter state.

`meter.stats()` copies a coherent snapshot. Counters saturate. Before
saturation, `joined = pending + notified + timed_out + abandoned`.
The measured interval runs from registering the subscription after
releasing the cache lock until receiver retirement. The elapsed duration
sums retired intervals, including overlaps. It excludes active waits and
can exceed wall time. A drop before observing a wake or timeout counts as
abandonment. No meter lock spans a cache operation, await or callback.

| Observation | Interpretation |
| --- | --- |
| `expired` | The reservation was already past its shared deadline. No subscription. Check expiry before the follower limit. |
| `limited` | The subscriber, range or byte limits prevented coordination on an eligible miss. No subscription. |
| `notified` | The producer retired. Its result could have been dropped, rejected or published. |
| `timed_out` | The admitted caller observed a timeout. The producer still owns its reservation until it retires. |
| `recheck_hits`, `recheck_misses` | Cache lookup after an admitted wait and the caller's interrupt check. A cancelled read can retire without reaching the lookup. |

A first provider probe, ordinary hit, producer or unverified read cannot
count as a join. Check the physical request meter for actual fallback
GETs and the delivery receipt for EOF. A snapshot concurrent with a
wake can precede the recheck. Require drained tasks before interpreting
final totals. This is an opt-in Rust reader observation. SQL exposure,
per-task attribution and scheduling policy remain separate work.

Exercise `reuse::ranges::` in both feature profiles. Use a paused clock
for 16 simultaneous subscriptions, replacement after cancellation,
shared expiry, dropped futures and pressure. The loopback controls
check distinct openings, same-opening task clones, producer loss,
revocation and independent rechecks after notification.

### Paused scans and concurrent spill

Recheck session permission at each candidate, hit and publish. Opting out
after a cursor's first batch bypasses the instance for remaining reads,
including physically separate row groups in that file. Preserve If-Match
on misses. A cursor admitted without an available owner must not switch
to private retention after RESET. A later scan may obtain a fresh client.
With manifest length trust disabled, avoid launching an idle owner.

Charge retired resident bytes until disk IO releases them. Never allocate
the replacement while the victim is in flight. Concurrent fills that find
a pending spill deliver their verified data and decline admission. Hit
checks continue to use the ordinary index. An embedded HTTP failure
discards the affected identity. Independent files remain reusable.
A fresh open can repopulate the failed file. Keep the legacy whole-pool
quarantine for the explicitly private PostgreSQL policy.

## Object and block identity · 2026-12-13

A block offset is meaningful only inside an admitted file generation.
The same filename, byte range, size and ETag may occur in two unrelated
catalogs. Use a hierarchy for hot storage, disk and promotion alike.

```text
owner budget
  |-- PG     database + role + foreign server + mapping + catalog path
  |-- native installation + enrollment + witness + native catalog path
  |-- REST   installation + enrollment + witness + REST catalog path
        |
        +-- storage authority and bucket
             +-- table UUID / snapshot ID / schema ID
                  +-- full object key
                       +-- declared length and strong validator
                            +-- [start, end) with complete coverage
```

The two top-level host types have separate digest tags. Within recorded
runs, distinguish native from REST. Hash fixed-width fields and frame
variable-length components individually. Use raw PostgreSQL bytes to
avoid loss through text conversion. Neither joining path components with
a delimiter nor taking the basename preserves this identity. No raw
credentials go to the owner. The versioned SHA-256 ID indexes a candidate.
Length and validator are evidence checked on each new lease, outside the
ID, so a replacement cannot masquerade as a compulsory miss. A changed
object under a new authorized snapshot gets its own ID. An existing
lease cannot splice a new generation into a partially cached file.

| Host | Catalog coordinates and lifetime |
|---|---|
| PostgreSQL | Endpoint, warehouse, namespace and remote table, plus the four local OIDs above. A local relation alias and eligible FDW/managed reads of the same published cut can reuse bytes. A different mapping or remote name starts cold. The IPC address and the SQL alias do not identify the data. |
| Embedded native | Bind installation, authority, profile, binding, generation, reference, root and manifest witness. A host supplies ordered resolver components via `S3PublishedTable::with_catalog_identity`. Glue supplies endpoint, catalog ID, database and table. Missing or empty native components bypass cross-open reuse. |
| Embedded REST and ProximaDB adapter | The same recorded enrollment checks precede the REST catalog identity, namespace components and remote table. Share one handle only within a host authorization domain. A new operator must perform its own grant and storage checks. |

A failed instance probe cannot evict the backend's private copy. An HTTP
error that disables a private pool must leave the independent owner usable.
An embedded failure forgets only the affected object. An instance client
cannot invalidate server entries, even after a denial. Each subsequent
open still needs successful provider validation. Through the range-cache
path, a leader starts the owner only after an eligible data plan exists.
Budget-enabled session preparation can start the ledger owner earlier so
eager delete files are admitted before they open. A manifest-only count
takes no read-window credit. Workers may join an existing owner.

## Superseded

2026-12-22 · The helper pool (S2) gave each worker a private share of the
queue and delivered files in inventory order. S4c opened the next files
only after the caller had drained all the files of the previous request, at
most `lakehouse.file_open_concurrency` (default 1) at a time. The rule
came from the wish to match a serial scan row for row. It made helpers
nearly serial: a worker ahead of the caller fills its share and stops, so a
file of many more batches than the queue holds is decoded while nobody else
works, and at the default setting one file was open at a time. The
comparison this experiment exists for would have measured the queue rule
rather than threads against processes. A batch wider than its share also
failed a scan that succeeds serially. Delivery is now unordered.

2026-12-20 · The parser previously left a final cache link to adoption
and fell back to the original path when the parent could not resolve.
That missed aliases above missing names. Check the existing prefix and
refuse final links and ambiguous paths during parsing so the setting
and owner agree before adoption.

2026-12-17 · Decision evidence asked for p50/p95/p99 without qualification. RULES §10 caps per-arm timing samples at three, which report median and range; percentiles apply to the concurrent-session distributions.

2026-12-16 · M1 and the first M2 header reuse change deferred growth
under admission until overlapping buffers could be charged correctly.
One complete projected range now has its own retention grant through
the last slice. Per-column replacement remains excluded because it can
strand unread pages and displace a later column's execution credit.

2026-12-16 · The first host recovery path waited for every booked backend
to present itself. Idle cache holders blocked unrelated reads indefinitely
after a worker replacement. The owner now restores every committed grant
before serving and admits against the remaining capacity. Generation checks
still decide when an unacknowledged grant may be reclaimed.

2026-12-16 · M1 initially reserved a heuristic open-wide slot envelope
and halved it under pressure. Actual footer, fallback and eager reads
could exceed that envelope. The opt-in admission path now debits exact
demand buffers and reserves eager payloads in full. The adaptive policy
remains available with the budget off. Measure its inclusion under the cap
only after the overlapping buffers have explicit lifetimes and credit.

2026-12-14 · The earlier scale discussion proposed reserving ranges
during simultaneous cold starts. Narrow this to exact missing intervals
of an independently established generation. Today the first cold GET
obtains the validator, so a reservation cannot safely replace that
request. Retain the original experiment above for comparison.

## Superseded · 2026-12-13

The original exclusion of all bound SQL profiles remains in force today.
The proposed scoped domain narrows it only after independent validation
and the denial and replacement gates. Shared capacity remains separate
from permission to reuse an object.

The first owner prototype treated PostgreSQL mapping, UUID, snapshot,
schema and storage key as sufficient. Native S3 relied on enrollment
alone to distinguish resolvers. Two remote names could point to the same
underlying table and unwittingly share validation state. The hierarchy
above adds the catalog path and preserves intentional local aliases.
[Regression evidence](fixtures/instance-cache/README.md#catalog-and-object-isolation)
covers both policies and recorded hosts.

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
* Proposed admission charges the main backend even if it only drains
  results. Count workers across all Gathers and helpers against a single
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

The [reader tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/scan_helpers.rs)
and [owner socket test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance_tests.rs)
exercise Rust threads only. PostgreSQL still starts no scan helpers.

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
runs only in Rust tests with host integration. A caller supplies one
file index in an admitted, scoped plan. The runner owns the projection and
join predicate, opens a private cursor on the existing runtime and calls
the SQL reader's batch path. Only the projected Arrow arrays, file index,
absolute batch start and live row indices cross the thread boundary.
Only live indices identify results. A row's file position is the batch
start plus that index. Private delete columns and borrowed spans stay on
the helper. The receiving thread still needs to build its own SQL views
before a future backend can use the results.

Admission replaces the root's host probe before any helper open and
removes the task probe. The same Rust token covers the root, storage I/O
and the checks around each pull. Only direct managed preparation can
admit a helper. Recorded replay is identified at snapshot selection,
including when the caller uses no cache. Generic preparation, owned
streams and imported worker plans never inherit eligibility. The runner
also declines unscoped plans, existing cancellation tokens, recorded
caches, static cache grants or instance clients, and hosts with an
enabled memory budget. Keep these paths serial until their admission
and lifetime requirements are met.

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

Without the host budget, charge the capacity of the live index vector
and the Arrow buffers, including validity buffers and child arrays.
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
SQL interrupt polling, backend signals, resource admission and the
foreign function interface remain separate gates.

### Scan helper C interface (S3)

The [host ABI](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/ffi/scan_helpers.rs)
exports the helper operations. Only direct managed preparation in a Rust test
sets the admission flag. In production a valid session still declines
helper execution and both SQL readers keep their existing pull loops.
Neither replay nor a worker import inherits that flag.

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
repeated stops. Before a backend can opt in, apply the safety and
admission gates above. Account for all plan storage, avoid duplicate
conversion, reconcile the continued-file flag and per-task join pruning,
and preserve the SQL fallback for cell text. These entry points alone
do not provide a backend exit hook or file-open permits.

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
that both pools are gone before the origin responds. Production
admission remains closed. PostgreSQL signal delivery, fork boundaries,
registration of an exit callback and the remaining resource and SQL
gates still need backend tests.

### PostgreSQL helper admission (S4b)

The fork registers two settings. SQL scans still use their existing
readers at every setting. Only the admission fixture requests permits.

| Setting | Scope | Default | Range |
|---|---|---|---|
| `lakehouse.scan_helpers` | User, requested helpers per scan | 0 | 0 to 1024 |
| `lakehouse.scan_helper_server_limit` | Postmaster when preloaded, otherwise internal | Twice the available CPUs at module load, capped at 2147483646 | 1 to 2147483647 |

[Process workers and helpers](../../../src/backend/access/lakehouse/read_planning.c)
share the participant calculation. Reserve one CPU for the OS with
a floor of one participant. Apply a positive `lakehouse.scan_parallelism`
cap and count the backend itself. Both serial overrides still apply.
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
is available to the fork. Production SQL still starts no helpers. The
backend owns the CPU grant for the scan. It acquires file-open permits
only when the pool asks and releases them before returning a batch.

* A negative pull result `-N` leaves both outputs invalid. The owner
  requests at most N permits, and at most one per granted helper.
  `lakehouse.file_open_concurrency` widens a single reader and does not
  limit helpers. The same DSM counter, waiter precedence and interruptible
  wait serve synchronous and helper opens. Pass the actual grant to
  `pg_datalake_scan_helpers_open`. It accepts one through N exactly
  once per request, and a partial grant leaves the other files for the
  next request. Invalid grants return 2 without authorizing work.
  Repeating a pull before a grant repeats the request.
* Until a nonempty batch has been delivered, one worker reads one file.
  Empty or filtered files do not enable speculation. After visible output,
  request one file for each idle worker, and at most 32 files at a time. The caller
  waits while files open, so ask only when the queue is empty or at least
  half the workers are idle. Files excluded by the join bounds are never
  requested.
* Each worker reports completion after opening its private cursor and
  before publishing batches. The owner waits for all granted opens,
  polling its interrupt probe outside the queue lock. A full result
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
synchronous reader waits. End-to-end signal and fork tests with live
pools, memory and cache authority, task pruning, planner eligibility
and managed row and TID parity remain prerequisites for SQL use.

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
allocations that already use the budget interface. Ordinary managed and
foreign scans still start no helpers. Keep budgeted read plans ineligible
until the plan, decoder scratch, queued batches and retained results
are all covered through final release.

### Helper output credit through the last consumer (S4e)

A [budgeted transfer](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/scan_helpers/output.rs)
funds the batch with one shared grant. S4s below credits an existing
index reservation toward the total. This is exercised with
scripted tasks and the Linux owner. Budgeted plans remain ineligible
for the real reader. Neither SQL reader starts a helper.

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
  per-plan and optional shared Reader admission independent of 21a.
* Private indexed output can still contain deleted rows. Never expose it
  as a public visible batch. Detach flat buffers from decoder storage and
  charge each copy, even when different arrays overlap. Move the existing
  live indices and fund their full capacity through the last slice.
  The [helper adapter](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/scan_helpers/output.rs)
  checks the queue limit before debiting the pool.
  Leave the unbudgeted queue on its existing path.

Run the [ownership tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/retained_batch/ownership_tests.rs)
also without host integration. The Linux owner tests still exercise the
scripted PostgreSQL adapter.

### Backend-issued execution credit (S4h)

The [06h threading contract](06h-lake-io-frame.md#decision) applies to
the [private pool](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/scan_helpers/pool.rs).
With the budget enabled, a nonempty scripted pool needs an explicit
execution byte limit independent of its queue limit. The backend reserves
that entire amount once before starting any worker. Refuse a zero limit
or an unfunded request before dispatch. Empty pools and requests cancelled
before launch take no grant.

* Install only local execution credit on a funded worker. All workers,
  including unbudgeted workers, lack access to owner transport and
  address refresh even through a captured client. Do not give a helper
  the backend's instance cache or permission to spend retention credit.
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
and SQL helpers disabled. Public Reader output stays under
`ReaderAdmission`.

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
* Include string descriptors, spans and copied UTF-8 or rendered decimal
  bytes. A decimal column switches to text if any non-null value cannot
  fit the narrow representation. Release the speculative integer vector
  before allocating the larger representation.
* Refuse a shortfall or a renderer without a bound. The
  [caller](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/ffi/scan_helpers.rs)
  frees vector capacity and invalidates prior pointers on the next pull
  or stop. On failure, return no batch, join workers and keep the error
  terminal. Reuse the reserved share across successful pulls.

These bounds cover the requested capacities of column vectors and string
contents in the scripted path. Allocator overhead, error messages, the
plan storage, metadata, worker conversion, decoder scratch, other temporary
storage and PostgreSQL slot conversion remain outside this calculation.
The worker still checks conversion before its row filter. Keep both SQL
faces and real budgeted helper plans ineligible pending the remaining gates.

### Sharing one admitted inventory with helpers (S4j)

The [Reader](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_binding/read_task.rs)
keeps the ordered scan plan and loaded delete membership together.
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
* Give each helper pool its own root with its Rust cancellation token.
  Keep host probes, storage credentials and cache clients outside the
  shared inventory. Preserve the serial fallback and existing eligibility
  checks. Parallel PostgreSQL processes still use the owned plan export
  and supply their own credentials. Import grants no helper eligibility.
* The [signed fixture](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_task_tests/scan_helpers.rs)
  checks position and equality deletes after session exit and independent
  cancellation. The [pruning tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_task_tests/integer_filter.rs)
  cover late refusal and private in-place selection.

Sharing removes the per-pool copy of tasks and loaded deletes. It does
not bound their storage. Before enabling budgeted plans, charge the
inventory through its last reference and bound remaining copies, including
schema, projection, predicates and root state. SQL helpers stay disabled.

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
ineligible and SQL helpers stay disabled.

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
before their first allocation. SQL helpers stay disabled.

### Skipping files before helper opens (S4m)

The [Reader](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_binding/read_task.rs)
uses the same manifest and partition evidence for serial task checks and
helper scheduling. An absent hint keeps every task. Where the evidence
cannot exclude a file, keep it. A [helper plan](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/scan_helpers/unit.rs)
uses its snapshot of the join predicate at begin, including at file open.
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

A session rewind cannot update an existing pool's snapshot. PostgreSQL
owns build completion, hint retirement, skip counters and the unpruned
retry when a probe still owes its first slot. Before SQL use, stop and
join before replacing a hint or rescanning, and prove those host
decisions with helper observations. SQL helpers and real budgeted plans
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
This adds no SQL routing or worker-plan fields.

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
read failure or rescan, use release alone. Never use a partial snapshot
as evidence for a retry.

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
The SQL scans still use their existing paths. End-to-end helper rescans,
managed overlays and per-file telemetry remain gates before activation.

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
Capture alone opens no file and reserves no helpers. A future SQL
caller must pass that saved decision at first demand.

The [permit check](../../../src/backend/access/lakehouse/scan_helper_admission.c)
accepts only an explicitly serial classification. A missing statement or
node fails closed. The existing checks for a parallel worker or active
parallel mode remain in force. When `lakehouse.scan_helpers` is positive,
`EXPLAIN (ANALYZE, VERBOSE)` reports `Lakehouse Helper Plan` on managed
custom scans. It describes the original plan only. SQL helper execution
remains disabled.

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
authorization, memory admission and SQL result parity need their own
evidence. Managed and foreign scans still start no CPU helpers.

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

A worker uses typed column views to validate values and apply the row
filter. A caller later builds its own views to return the batch. Use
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
  It follows the allocation across moves and checks six free and
  refund pairs. Use the same source revision for the probe and binary.
* A funded worker debits its pool before constructing any column.
  Charge each projected occurrence and all physical rows, including
  deleted rows when a batch has survivors. Skip private equality keys.
  An empty projection costs zero view bytes. An entirely deleted batch
  skips conversion.
* Keep the debit through conversion and filtering. Drop the views
  before returning the credit. An unknown size, arithmetic overflow or
  shortfall terminates the cursor before conversion. A conversion error
  also ends the cursor and returns the credit. Neither path contacts
  the backend owner.
* [Scripted worker tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet/helper_view_tests.rs)
  exercise exact and short funding, competing debits, filters, hidden
  columns and conversion errors. The [transfer test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/scan_helpers/pool/tests.rs)
  holds each kind of slice last and checks recovery on queue and
  credit refusal. Decoder scratch, projection storage, allocator
  overhead and error strings are outside this calculation. Real budgeted helper plans and both
  SQL entry points remain closed to helpers.

### Check read eligibility before helper setup (S4t)

The [prepared read](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_binding/read_task.rs)
decides whether it can supply the current direct managed helper cut.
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

This check grants no new eligibility. Ordinary managed SQL, worker
imports, recorded reads and the FDW remain ineligible. Static grants,
instance cache clients and existing root cancellation tokens still
prevent helper setup. The regular build continues to refuse all plans.

### Check grants on resume and fund per-file projection references (S4u)

The [host](../../../src/backend/access/lakehouse/scan_helper_admission.c)
binds a backend authorization check and its scan-owned context to each
private helper grant. Require a positive check before Rust begin, before
each pull, after acquiring file permits immediately before dispatch, and
before publishing a batch or EOF. Only the backend calls it, outside Rust.
It must not open files or change admission state. The Rust interrupt
probe remains separate and cannot throw.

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

The fixture supplies simulated authority. Ordinary managed scans still
need their own role, grant and rescan checks. Neither production SQL nor
a funded real plan becomes eligible here. Retained cursor names and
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
demand there may be no session to rewind. Ignore partial helper statistics.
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
workers and cursor. Only the private fixture supplies this callback.
The probe owner still decides when it is safe to rewind. This check
does not authorize restarting after visible output or cover shared
parallel hash state.

These checks exercise a private helper pass. Ordinary SQL still needs
executor ownership of the session, slot and task state, and retirement
of all affected probes when a shared join build changes. Neither the
TableAM nor the FDW starts a pool here.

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
equality keys and one index vector per key in the same debit as S4v.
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
number of requested columns, including every private key occurrence.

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
