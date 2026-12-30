# One read policy across disjoint scan tiles

See the [scan ledger](06o-portable-advice.md) for the 2026-12-27
scope. Only evidence and PostgreSQL shadow checks resume here.
Python and ProximaDB adapter changes remain deferred.

**2026-12-21 · Design target.** Controllers describe intent and grant
resources. Anvai Lake I/O chooses local physical work. The host schedules
the result. A change in transfer strategy must leave ownership of visible
rows unchanged. The [v1 profile](#first-boundary--physical-preferences-v1)
implements the preference handoff. [Process-local range admission](#process-local-range-admission-2026-12-21)
bounds active requests and requested bytes across participating tiles.
Distributed grants remain a design target.

The [current file tile](02d-embedded-published-reader.md#file-tiles-for-host-scheduling)
is the unit a prepared published plan can hand to a host. The
[portable planner](06f-portable-planning.md) already groups files by
ordinal. Within a file, today's reader makes local range decisions.
Treat the finer levels below as internal planning domains. Dispatch to
another worker below a file boundary is a future capability.

## Where to make each decision

```text
 PostgreSQL leader       Python job       ProximaDB        scheduler
    SQL scope            local options     adapter          grants
         +-------------------+----------------+----------------+
                             |
                preferences + proofs + ceilings
                             v
 Anvai Lake I/O   prepare one authorized, pinned inventory
                             |
               +-------------+-------------+
               |                           |
         file tile [0,2)             file tile [2,3)
           /         \                      |
         F0           F1                    F2
      [0,3)         [0,1)           groups [0,4)
    group ids         |               /        \
                      |             [0,2)     [2,4)
                      |              keep      prove empty
                      v
           demanded logical rows and physical leaves
                      |
             +--------+---------+
             |                  |
       decode demand      validated coverage
             +--------+---------+
                      |
          missing intervals + eligible alternatives
                      |
         reserve -> fetch -> verify -> Arrow output
                      |
         host applies residuals and owns publication
```

Each interval is half-open in its parent's coordinate system. F0 group
zero and F1 group zero are different work. A file ordinal identifies an
occurrence in the frozen inventory, even if two entries refer to identical
bytes. Never deduplicate result rows by object key, value or cache block.

| Level | Irreversible choice for this assignment | Local freedom that remains |
|---|---|---|
| Admission | Identity, inventory order, field mapping, visible cut, deletes, proof domain | Recheck live authority at use. Refusal stops the affected operation. |
| File tile | A contiguous run of admitted task ordinals, using one recorded grouping policy | Place unopened tiles using estimates or affinity. Neither can reorder the inventory or change an issued boundary. |
| File and row group | File occurrence, original group and file-global row positions | Prune only with [sound evidence](02g-predicate-evidence.md). Skip empty work with explicit coverage. Retain unknowns. |
| Page and column | Physical dependencies for the surviving row domain | Align by source rows. Include dictionary, levels, predicates and hidden delete inputs. Without sufficient row and offset evidence keep the required chunks. |
| Byte delivery | Exact authorized object version and permitted byte domain | Subtract verified hits and coordinate pending fills. Compare legal windows under [02h](02h-parquet-fetch-planning.md). Schedule within live credits. |
| Output | Visible row multiplicity, output order where promised and residual obligations | Batch differently under the same retention budget. Apply a global limit, reduction or commit only at its declared owner. |

## Keep row ownership and byte reuse separate

Partition the parent's assigned domain exactly once. A completed parent
accounts for every assigned ordinal as either successfully processed or
excluded by a valid proof. Check disjointness and the union against the
expected set. Counts alone cannot detect a duplicate replacing a missing
unit. A cancelled cursor has a consumed prefix and an incomplete remainder.
Never mark that remainder empty or advance a restart checkpoint past it.

Physical spans may overlap. Two consumers can require the same footer,
dictionary, index or page across a boundary. Normalize overlapping demand
within one compatible object, generation and authority domain. Let one
producer fetch a compatible missing span and give consumers bounded
leases. An in-flight fill can fail. A waiter must recheck its own grant and
the completed version before reading. Incompatible domains acquire their
own bytes even when that duplicates traffic. [21a](21a-instance-ranges.md)
owns sharing and eviction. A hit changes I/O, never the assignment.

For example, two row domains require bytes `[100,180)` and `[160,240)`.
With verified coverage `[140,200)`, their missing intervals are
`[100,140)` and `[200,240)`. A single larger GET re-fetches 60 bytes.
Charge them even though the reader already owns those bytes. If two
requests can run together, merging may save a request and no waiting
time. A footer shared by both contributes once to physical traffic and
remains a dependency of both. Sum physical attempts at the producer,
logical demand at the consumers and elapsed time at the parent.

A complete-object digest alone cannot prove a partial response. Keep
[standalone publications](09c-parquet-resolution.md) on their qualified
verification path. Iceberg resolves snapshots and deletes before the
common physical planner. A future log format must resolve removals and
deletion vectors before supplying the same evidence. A managed overlay
stays with PostgreSQL. Never reinterpret an inaccessible table as plain
files or turn a cache hit into authority.

## Scan evidence

**2026-12-27 · Target for [08d](08d-join-cardinality.md) gate 3.**
Add one read-only scan evidence record and advertise its revision
separately from preferences. This extends the existing evidence input.
Leave preferences, constraints, resources and observations separate.
No second settings envelope or per-tile copy of the host configuration.

Bind evidence to table, snapshot, schema, projected field IDs, predicate
and delete scope. Identify coverage, units and source. A host verifies
authorization, parameter bindings and visibility before reuse. A
published snapshot cannot describe a whole cut with additional rows.
An absent or mismatched capability supplies no new planning evidence.

Each measure distinguishes exact values, directed bounds and absence.
Preserve observed zero. Keep partial observations scoped to their input.
Record requests and bytes separately from rows inspected. Distinguish
initial reads from repeats under stated cache and validation conditions.
A rewind capability cannot prove zero requests or zero decode work.
Keep lookup support separate from the presence of a local index in
another relation. Never convert file count directly to request count.

Reuse existing core manifest statistics where valid. An observation
cannot promise future work. Do not issue fresh remote calls to fill an
unknown during planning. The host decides whether to apply a bound.
The [delivery ledger](06o-portable-advice.md) records implementation.

### Parquet reuse observations

The [21b proposal](21b-parquet-metadata.md#evidence-and-rollout) scopes
physical metadata observations to the existing scan evidence input.
Report attempted and completed parses, lookup coverage and bytes by
component when observed. A match after acquisition says nothing about
origin work avoided. Bind current field, predicate, delete and authority
scope before any export. Leave unobserved components unknown. Keep
physical read preferences unchanged.

### Observing selected rows

**2026-12-30 UTC.** [ReaderObservation](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/shadow.rs)
folds authorized live positions before host slot filling. The host supplies
a stable two-field projection, a strict integer equality and increasing
positions from each batch exactly once. Discard the pass on refusal.
The host must verify complete delivery, stable bindings and visibility
at EOF. Only then can it call `finish_evidence` with the verified
predicate and input scope to publish exact survivor rows through
`ScanEvidenceV1`. Missing scope leaves no reusable evidence. PostgreSQL
only logs local diagnostics and does not persist a scope or export facts.

For each task, model work as live positions times both fixed-width
column sizes plus survivors times the value width. Count nullable
positions at full width. Exclude validity buffers, allocator overhead
and compressed storage. Report the peak task weight to expose skew.
Apply the existing contiguous tile policy to those weights, keeping
one unfinished task and one open tile. The defaults allow 32 files
and target 64 MiB. An oversized task stands alone. Missing task
ordinals, even from a file with no live batch, invalidate this sample.
The weights describe logical payload. Physical projected bytes,
decoder work, requests, repeats and elapsed time remain unknown.
No changes to scheduling or `ReadPreferences`.

### Rust evidence v1

The shared contracts crate exposes `scan_evidence::ScanEvidenceV1`.
Its `capabilities()` reports revision 1 for in-memory Rust consumers.
This describes a record type. It neither adds a settings field nor
promises that a particular reader can report any given measurement.

Supply an already resolved run input with its ordered projection and
metadata witness. Bind the predicate including parameters, data and
delete inventory, authorization and visibility context, and read
conditions with host-supplied identities. Absence of a predicate means
no restriction. Omit the record if scope is unknown. Revalidate access
and freshness independently. This trusted interface cannot certify
the supplied identities, coverage, counts or the future cache state.

The `complete` accessor requires the supported revision, full coverage
and identical scope. Diagnostic access through `observed` can include
partial input. Never extrapolate that observation to a complete scan.
Counts are unsigned 64-bit quantities. Each present measure carries
manifest or observation origin and exact, inclusive lower or inclusive
upper status. Unknown measures default to absent. Capability flags
for point lookup and rewind distinguish absent from false.

Report visible rows, data files, projected bytes and, separately for
one initial pass and one repeat, requests, fetched bytes and decoded
rows. For a verified inventory of published data files, the constructor
`ScanFacts::from_inventory` records file count exactly and physical
record count as an upper bound on visible rows. It supplies no network
counts. Neither caller-owned overlays nor downstream join results fit
that bound. This step provides no new SQL, ABI or serialized form.

### Manifest producer

On a statistics head miss the Rust core derives inventory facts from
the same planned data tasks as the existing manifest metrics. Sum
nonnegative record counts with checked unsigned 64-bit arithmetic.
Do not reuse a saturated count. Include position and equality delete
files in inventory identity. Do not subtract their record counts.
Neither their applicability nor the number of distinct visible rows
removed follows from these counts.

Use SHA-256 over the ScanUnit `write_inventory` bytes in plan order,
including delete descriptors. Withhold the new facts on a UUID
mismatch, unrepresentable schema ID, rejected inventory encoding,
negative data record count or overflow. Hashing adds local work on
composition. A memo hit reuses the result. Recheck authorization and
freshness separately. Demand, route, policy, validation and cache
conditions still bind observed work. They do not enter this inventory
digest. Retain the full scope check for a complete observation.

The read-only C getter `pg_datalake_stats_head_scan_facts_v1` copies
a row ceiling, exact data file count and 32-byte inventory digest to
caller storage. Missing facts or a null argument return false without
writing. The getter performs no I/O. Opening a head can contact the
catalog and storage. Do not open one to collect shadow evidence.
This is a projection of manifest facts, with no assertion of full
scan scope, reader requests, cache state or managed overlay coverage.
The existing dynamic statistics DEBUG1 message in PostgreSQL adds
the published row ceiling and data file count as detail on success.
Keep the digest private. No planner decision consumes the new facts.

### Published projection bytes

For each top-level primitive field, sum the manifest `column_sizes`
by Iceberg field ID over every data task in the statistics head.
Reuse the inventory checks above. A complete nonnegative sum in
unsigned 64-bit range gives `projected_bytes` for that one field,
exact for the reported sizes. Zero is valid, including an empty
inventory. A missing size, negative size or overflow leaves the
measure absent. Exclude delete files. Keep the unprojected facts
independent of the choice of fields. A memo hit reuses these sums.

The read-only C getter `pg_datalake_stats_head_field_bytes_v1` uses
the same zero-based schema index as the column statistics getter.
It returns false without writing on absent evidence, an invalid
index or a null argument.

In the PostgreSQL FDW, report a DEBUG1 sum for the distinct projected
attributes, including local filters. Use only an available dynamic
entry for this relation and snapshot selector in the planning cycle.
Require a plain base relation checked as the caller, table SELECT
and unambiguous attribute matches. A view checked as another role
cannot use the caller's entry. Nested planning shares this memo, so
also require the role that populated the entry to match the active
role. This condition applies only to the diagnostic. Abstain for
an empty attribute list (including whole-row references), incomplete
coverage or overflow.
Do not open a head to obtain this diagnostic.

This measures published data columns before pruning. It excludes
footer reads, extra fields required by deletes, range coalescing and
cache effects. Leave fetched bytes, repeat work and host costs alone.

### Shadow refresh comparison

The managed visibility tests compare physical work on a supplied
horizon using the shared `work` arithmetic. The refresh comparison
and its adapter are private test support in `pgdatalake-core`.
Neither library exports them. They never choose a SQL path.
The host admits reuse for identical evidence, partial refresh with
verified reusable parts, or neither. Always compare a full rebuild
when it fits the peak byte limit. A known over-budget option drops
out. Unknown peaks on eligible options prevent a choice.

Use the existing `work` totals for requests, fetched bytes and decoded
rows. Include setup, validation and downstream work in the profiles.
Peak memory is a separate constraint. The baseline is the host's
existing behavior and needs no new grant. Ignore unused repeat costs
for a single use. No positive horizon, unknown required work or
overflow means abstain.

Choose a candidate only if it costs no more in all three dimensions
than every feasible alternative and beats the baseline in at least
one without worsening another. Prefer reuse or partial refresh on
an exact tie with rebuilding. A tie with the baseline or a tradeoff
keeps host behavior. This shadow rule predicts neither time nor price.
The [managed adapter][managed-shadow] supplies eligibility. No
preference wire or tile assignment changes.

[managed-shadow]: 06o-portable-advice.md#managed-refresh-shadow

## Expose intent through a single controller contract

Preserve the [06e ownership and override order](06e-lake-io-transition.md#control-ownership-across-hosts).
Keep separate typed inputs with distinct lifetimes. Do not serialize a
host's entire configuration into a tile or add a flag per hierarchy level.

| Input | Controller supplies | Anvai Lake I/O owns |
|---|---|---|
| Preferences | Sparse fields from profile, server, session and request, with origin for diagnostics | Resolve overrides once. Derive dependent defaults after overlay. Use the [seven existing fields](02e-read-window-policy.md#physical-read-preferences-2026-12-21). |
| Constraints | Maximum permitted actions, bytes, opens, requests, deadline, cancellation and a live grant handle | Intersect ceilings. A child can narrow them. Deny when required semantics cannot be honored. |
| Evidence | Typed legal predicate, projection, pin, completed join evidence and any required residual | Validate applicability and freshness. Derive the physical leaves, candidate ranges and safe fallback. |
| Resources | Host admission, owner handles, runtime and cancellation ports | Reserve before work. Account for actual lifetimes and return the unused share. |
| Observations | Optional sink and deployment costs | Emit requested, effective, admitted and performed work separately, with decision reasons. |

```text
 library defaults -> caller profile -> server -> session -> request
                                     sparse values, last present wins
                                                     |
                                           resolve derived defaults
                                                     |
          hard ceilings + capabilities + live grant -+
                                                     v
                    immutable scan settings and limits
                                                     |
               local evidence + shared credits ------+
                                                     v
                   legal action or explicit refusal
```

An omitted field inherits. Preserve explicit false and zero with each
field's own meaning. PostgreSQL already applies role privileges and
transaction rollback. Forward its resolved snapshot. A server default
may be overridden. A mandatory cap cannot. Do not infer a cap from an
ordinary preference. Validate malformed external inputs at the existing
adapter boundary. Preserve each existing ABI's fallback for legacy values.

### Resolve combinations without more switches

* **Growth** sets the permitted lookahead horizon. Off leaves ordinary
  decode demand intact. Auto and Budgeted require actual continuation
  for promotion. Bulk changes only eligible early work. A sibling pulling
  a second batch does not prove this consumer will continue.
* **Coalescing** chooses the shape of admitted bytes. Touching, positive
  gaps, dense groups and bounded first-batch overlap have different
  eligibility rules. Preserve explicit gap and threshold behavior. A
  request for no optional expansion must suppress all widening actions
  jointly. A host that cannot express that constraint on its pinned
  version must decline it. Do not silently implement it as growth Off.
* **Pruning** needs one-sided proof, independently of fetch policy.
  Late join evidence may exclude still-unconsumed work only when legal
  for that operation. Record skipped ordinals in place. Do not renumber
  a tile, change the inventory digest, retract output or cancel a fill
  another consumer needs.
* **Concurrency** schedules the remaining work. Distinguish worker,
  file-open, range and byte limits. A profile category or observed
  bandwidth cannot enlarge any of them. A mandatory one-request ceiling
  also constrains small first batches, even when their overlap preference
  is enabled. If a provider cannot enforce the ceiling, decline before
  dispatch. A preferred width of one alone is not such a ceiling.
* **Validation and retention** have independent clocks. Keep catalog
  configuration age, object validation age and retained bytes separate.
  Retaining a file does not renew permission or attest to a newer version.

### Worked resolution

Consider one controller profile with touching reads enabled, a 16 KiB
gap, a preferred width of four and ordinary Budgeted growth. The session
sets gap zero. The request asks for Bulk. A hard limit allows two requests
and one remains available. The effective preferences keep touching reads,
disable positive gaps, allow eligible early growth and request width four.
The hard bound is two. Dispatch at most one now. A second tile cannot
use the same permit. If the early action lacks credit, continue with
funded demand or decline. A later permit release changes availability
without editing the session or dividing the inventory again.

Report this as one explanation at the controller boundary. Show the
source of each requested value, the resolved settings, the binding
constraint, the chosen action and actual counters. Aggregate reason
counts per scan. Limit detailed samples and omit paths, keys, grant
material and predicate values. Keep owner metrics separate from per-scan
measurements. Never use a cache key, host alias or query number as a
policy selector.

### Controller mappings and compatibility

| Controller | Existing seam | Target exposure and verification |
|---|---|---|
| Fork and stock PostgreSQL | GUC snapshot, scan ABI and host admission | Both packages translate once. Parallel workers consume the same settings with their own authorized handles. Test SET LOCAL rollback and zero-worker fallback. Keep the managed cut separate. |
| Rust and embedded Python | Prepared plan or recorded run, optional owner and cancellation | Use Rust partial preferences. Expose one optional profile. Test omission, explicit false, zero, early close and a retained Arrow batch. No daemon required. |
| ProximaDB | Pinned adapter, typed filter, native or DataFusion consumer | Bind the same partial preferences at query open. Forward residuals and resource grants. Test the exact dependency revision before promoting it. Never duplicate byte scoring in either engine. |
| Hosted or distributed controller | Host assignment and live authority ports | Negotiate semantics and limits at admission. Keep credentials, private cache keys and process-local pointers outside tickets. Verify the same scan locally before remote qualification. |

Use a versioned capability description for new controls. It declares
the semantic revision, supported fields, units, legal ranges, defaults,
scope and whether a field is advisory or mandatory. Bind the effective
policy revision and deterministic grouping inputs to the host's verified
assignment context. Existing pins without that contract keep their
existing behavior. Never silently drop an explicit unsupported mandatory
limit. Return an unsupported preference to the caller before dispatch
unless the caller allowed downgrade. Surface any accepted downgrade.
This is a proposed extension to [06a](06a-release-contract.md), with
no change to deployed ABI layouts or existing ScanUnit tags.

## Bound the whole tree

Allocate independent pools for request slots, in-flight bytes, retained
Arrow buffers, resident cache, spill and execution reserve. For each pool,
outstanding child reservations plus parent-owned work must fit its grant.
Carve child shares from the parent, without charging the allocation twice.
Follow [06h F5](06h-lake-io-frame.md#foundational-items) for unavoidable
double accounting across allocator boundaries. Child sums include work
still draining after cancellation. Track cache owner capacity separately
from per-scan lease and copy costs. A worker count is never a multiplier
for the scan budget.

Example with six range permits and two files requesting four each.
Admit four plus two, or three plus three. A 2 MiB in-flight cap still
admits at most two simultaneous 1 MiB responses. Reserve against actual
response and decoder bounds before dispatch. Keep the drain reserve
available. When a grant shrinks stop new work, retire excess speculative
work and drain or fail under the existing contract. Never wait while
holding a credit needed by the only task that can make progress.

Split unopened work only before the assignment is frozen. Under skew,
place expensive independent tiles early when ordering permits. Reuse
idle permits within the same parent. Preserve ordered delivery with a
bounded reorder buffer or fall back to serial. A single large file stays
a singleton today. Before distributing its groups prove independent
decoder starts, absolute delete positions, boundary correctness, bounded
duplicate metadata and a supported ticket revision. Never split by
arbitrary byte offsets.

[06h F2](06h-lake-io-frame.md#foundational-items) and
[01k](01k-execution-decision.md#one-attempt-and-one-resource-budget)
own distributed assignment and retry. Only the authorizing host mints
a ticket. Check grant, epoch, ordinal, proof and trusted inventory before
data I/O. A restartable private aggregate discards an incomplete attempt,
fences old replies and starts from its committed assignment under a fresh
epoch. An exposed stream cannot replay its prefix transparently. Keep
[writer publication](06k-arrow-table-writes.md) and its durable winner
separate from reader completion.

## Process-local range admission (2026-12-21)

One host may give several prepared plans, their file tiles and recorded
runs the same `RangeAdmission`. Bind it before issuing the assignments.
The range owner contains capacity and counters only. Tile opens still
take independent cancellation tokens, even when scans share one
storage handle. Clones of a scan or statement authority share one
immutable handle template. Clone the handle for an individual open
before attaching an interrupt or range owner. Reusing a template
never expands the admitted scope. A cache hit needs no range reservation. A miss or
validation that reaches the storage range boundary takes a reservation
irrespective of window mode, width, cache tier or file count.

```text
          owner (2 operations, 8 bytes)
           /                       \
    tile A, fetch 5            tile B, fetch 4
    holds 1 and 5              holds slot, waiting for 4
           |                       |
        finish                  acquires 4 bytes
           +--------+--------------+
                    |
        provider attempts metered separately
```

Charge the requested compressed length, including any gap, before
issuing a range. A conditional one-byte check costs one byte. Require a
positive slot and byte limit within the semaphore representation.
Clip optional footer tails and ordinary window growth to the same
static limit. When a touching run or small batch cannot fit, keep
smaller legal reads. For a continued Parquet group, constrain each
union and whole-group candidate by the static parent byte ceiling. Preserve
smaller viable unions. Momentary changes in free capacity must leave
range geometry unchanged.
The final gate still checks every physical range. An individual range
larger than the entire allowance must fail before dispatch. A caller with a
smaller budget can choose smaller windows before starting a new scan.
Do not replay an exposed prefix. This
slice defers splitting a single fetch.

All requests acquire a slot then bytes, in the same order. A queued
byte waiter may hold a slot. No issued request waits for a further
permit to collect its own body. Keep both until body consumption,
error or cancellation drops the local future. Recheck cancellation
after waiting. Reject a larger declared response before collecting it.
For funded HTTP ranges, compare Content-Length with the Content-Range
span and the reservation at the transport boundary on every attempt,
including conditional validation and resumed reads. A contradictory
length must free capacity even when the server never sends the body.
A conditional 304 has no body to charge beyond its probe reservation.
For unsuccessful funded requests, retain the status and headers for
retry and failure classification. Discard error bodies before the SDK
can collect them as diagnostic text. A denial, failed precondition or
missing object must release its reservation even if no body arrives.
The gate bounds requested bytes in active local range operations.
Provider retries, an already transmitted request after cancellation,
network buffers, whole objects, HEAD, catalog traffic, retained windows,
decoders and Arrow output have separate accounting. Never equate an
admission with an HTTP attempt or a cache hit.

Use this gate for data ranges after preparing an embedded published
plan. Rust can attach it directly or through `ReaderAdmission`.
Local and Glue Python runs use the same optional pair on their
`ReaderAdmission`. Omitting both retains existing behavior. Supplying
one alone is invalid. Keep PostgreSQL's existing helper and server
admission, standalone full-object verification, and distributed grants
separate. A local counter cannot enforce a cross-process ceiling.

The [signed loopback test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs)
`range_parent_constrains_bulk_runs_before_issuing_demand` fixes the
file, projection and row group and varies the allowance. It checks
every returned value and the longest request. [Provider failures](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/storage/conditional_tests.rs)
cover cancellation, malformed bodies and cache hits. [Disjoint file tiles](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_task_tests.rs)
share the same grant while retaining duplicate keys, deletes and NULLs.

## Delivery gates

1. **Replay geometry first.** Compare exact and expanded compressed ranges
   over identical projections and known offsets. Record rejection reasons.
   Assert no extra provider requests from observation. Include a wide
   intervening payload, touching columns and an oversized file.
2. **Qualify the controller contract.** Replay the same intent and evidence
   across hosts at equivalent revisions and grants. Require equal effective
   settings and admitted alternatives. Exercise incompatible pins, missing
   cancellation, disabled expansion, a new grant and tighter session limits.
3. **Stress disjointness.** Use empty, unknown and oversized files, repeated
   object identities, duplicate keys, hidden equality columns, position
   deletes, overlapping pages and a late filter. Check the multiset against
   independent visible Arrow rows. Reject overlapping or missing assignments
   even when cardinality matches.
4. **Stress backpressure and replay.** Hold an Arrow batch, block a range,
   cancel a sibling, evict coverage and fail after partial private output.
   Require progress or explicit refusal, no leaked credits, no stale reply
   and one accepted contribution per ordinal. Repeat with zero spill.
5. **Promote only from matched evidence.** Keep serial, unweighted and
   skew-aware arms on the same pin, layout and resource budget. Compare
   first batch, total elapsed, physical attempts, useful and extra bytes,
   spill, peak credits, recovery and [cost](08b-io-cost.md). Separate cold,
   warm and mixed demand. Local replay cannot qualify multiple machines.

## First boundary · physical preferences v1

2026-12-21 · The first implementation carries preferences only. Keep mandatory
limits, grants, cancellation, predicate evidence, storage identity and
cache ownership out of the record. No field implies a right to read.
Anvai Lake I/O validates a versioned sparse record and resolves it
through the existing [preference order](02e-read-window-policy.md#physical-read-preferences-2026-12-21).
Reject unknown revisions, fields, duplicate keys, invalid types and
out-of-range values on this new boundary. Retain the existing fallback
behavior of direct Rust builders and the C ABI.

Use the Rust field names. A record has integer `version` 1 and optional
`window_growth`, `decode_batch_rows`, `coalescing`,
`parallel_small_ranges`, `range_prefetch_concurrency`, `group_gap_bytes`
and `whole_group_threshold_bps`. Omit absent preferences. Preserve
explicit false, zero and Off. A controller can inspect supported values
and preview effective settings for an interruptible file. Preview
never performs I/O or promises delivery.

```text
Rust builder       Python local / Glue        PostgreSQL GUCs
     |                sparse v1               |
     +-----------------------+-----------------------+
                             |
               ReadPreferences.resolve(true)
                             |
             worker snapshot (complete v1 in DSM)
                             |
          file open rechecks actual interrupt support
                             |
         demand + evidence + admission -> range plan
```

Only PostgreSQL uses the DSM step. Rust and Python pass intent
directly to file open. For example, an inherited coalescing choice
follows the final growth mode. Explicit false wins even with bulk.
A worker with no interruption path uses Off and serial reads for that
file. The next worker still receives the original choices.

`ReadProfileV1::capabilities()` describes the installed Rust reader.
`defaults` is a complete versioned snapshot for interruptible reads.
`fields` names the supported hints with their enum choices or numeric
bounds and units. Scope and advisory status apply to all entries.
A v1 input must be an object with named fields. Null, positional
arrays and an unknown hard limit fail before dispatch. There is no
downgrade negotiation in v1.

* **PostgreSQL.** A same-build leader carries the scan's resolved
  preferences with its immutable assignment. Import must validate the
  complete record before reconstructing the worker read, not just before
  opening storage. Re-evaluate interruptibility on each worker. Do not
  transport a cache entry or grant. Keep both PostgreSQL packages on the
  same export and import functions.
* **Python.** Local and Glue scans accept a sparse `ReadPreferences`
  object per call. Use one keyword, `read_preferences`. None inherits.
  Remove the standalone growth and decode keywords. Pass intent through
  the same Rust parser before authorization or provider access.
* **Other Rust hosts.** Keep the existing typed builder. New bindings
  can consume the checked record without reimplementing defaults.
  A downstream executable must update its pin before claiming support.

The versioned record does not implement distributed delegation of
ceilings, create a persistent wire format for plans or alter a file
tile's identity. These remain separate qualification gates.

## Superseded

2026-12-28. Move the comparison out of the shared planner.
Only the managed replay used the result.

2026-12-28. Test one physical comparison in isolation because
the earlier gate did not compare refresh alternatives.

2026-12-21 · The design-only statement “This document adds no runtime
flag, wire type or service” preceded the v1 preference record. The
handoff now needs a checked revision so a worker can reject incomplete
assignments. No daemon or additional PostgreSQL setting is required.
