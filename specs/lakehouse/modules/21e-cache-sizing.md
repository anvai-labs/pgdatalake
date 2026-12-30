# 21e · Where cache bytes live and how much to keep

**2026-12-30 · Code audit after #830 and sizing proposal.** For current
controls use the [settings reference](02i-settings-reference.md) and
[operator guide](02j-settings-guide.md#cache-capacity). The proposal
below introduces no registered settings or changes to admission.

**Today a larger tracked total leaves each cache ceiling unchanged.**
A 512 MiB instance cache can stay full while several GiB go unused.
With the budget enabled, a local limit and the instance ledger must
both permit the allocation. With it disabled, the local limits still
apply and can multiply across processes.

**Recommendation.** Keep one home per representation and scope. Make
ordinary RAM targets follow the instance total and observed demand.
Keep explicit operator ceilings hard, physical costs in bytes and
access rules independent. Start with sizing observations on partitioned
entries. No part depends on enabling [cross-grant linking](21c-range-payloads.md).

## Ownership before sizing

```text
       SQL admission, authorized cut, current storage handle
                             |
            +----------------+-------------------+
            |                                    |
     Iceberg objects                       Parquet demand
     pointer / list / manifest              eligible lease?
            |                                /          \
     backend validator                    no            yes
        + handle view                      |              |
            |                        handle block     one route
            |                                        /    |     \
            |                                 private  bypass  instance
            |                                    |                |
            |                               local spill     mount segments
            |                                    \                /
            +-----------------------------> current open and decoder
                                              |
                                  optional local descriptors
                                              |
                              Arrow batches + host visibility
```

This shows ownership choices. Direct reads may skip all retention.
Only eligible validated Parquet ranges use the right-hand shared store.
One PostgreSQL worker has its own process. Rust threads share process
state but some stores and counters are thread-local. Count actual owners
and concurrent opens. A pooled agent, SQL role and process are different
units.

| Entity and owner today | Retain where and why | What must stay separate |
|---|---|---|
| [Configuration](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/config_cache.rs) and [table answers](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/table_answers.rs) | Backend caches, up to 256 entries each. [Statement scope](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/scope.rs) also holds live observations and handles | Route, role, credentials, write epoch, statement and independent freshness clocks. Entry counts do not measure retained heap |
| [Iceberg validation](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/validate.rs) and [store](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/store.rs) | Backend validator holds qualified whole metadata bodies and proof. Handle blocks can also hold the same bytes | A mutable pointer without eligible validation must fetch directly. Keep each required manifest-list check or its existing confirmed statement proof. No access from a handle name alone |
| [Immutable blocks](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/cache.rs) | Process-local whole objects and exact ranges without a validating lease, including unsupported validators. Remote scope ends with last handle clone. Immutable local roots have their own lifetime | Full scoped key and exact interval. Do not fill a private block on a validated range hit or miss |
| [Validated Parquet ranges](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges.rs) | One owner per lease. Prefer the eligible instance path for turnover. Explicit private path keeps a local range pool. Each owner retains uncovered extents by scoped file | No private write-through, read-through or silent change of route on instance loss. A previously private entry can remain after a route change. Different grants stay partitioned |
| [Data checks](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/data_age.rs) | Instance owner keeps up to 16,384 recent checks outside the tracked budget. The reader decides whether one counts | A record cannot pin storage, extend an age or grant a new mapping access |
| [Parquet descriptors](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/cache/descriptors.rs) | Backend footer and eligible index or Bloom structures plus an exact copy of their parser input. A validated lease key can outlive a handle. Other remote entries follow the handle | Rebind schema, predicates, deletes and projection. Never transfer decoder state, parsing rights or a row selection |
| [Projected reads](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/read.rs) and [staged batches](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/staged.rs) | Execution window and copies belong to a read. A retained projection and staged Arrow prefix use retention credit when tracked | Temporary working data has live consumers. No shared result, private overlay, key material or spill of one reader for another to discover |

### Which duplicates to remove

1. **Whole metadata inside one backend first.** In `fetch_and_keep`
   the validator can construct an immutable copy for `Store::insert`
   before that store checks credit. `keep_bytes` can then make a second
   funded block copy. Even a validated hit can copy out to a caller
   and back into a handle. Check the [windowed path](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/validate/window.rs)
   too. The [existing fixture](fixtures/memory-budget/README.md) reports
   4,437 bytes in both layers for its small case. It cannot price a fleet.
2. **Propose two local references to one immutable body.** Acquire once
   before allocating for retention. Link only the exact accepted result of
   that read after its current checks. A validator may replace its entry
   while a statement retains the old body. Give each index its own logical
   charge, LRU, invalidation and metadata cost. The allocation keeps one
   physical receipt through the final pin. If just one index admits,
   retain only there. If neither admits, use the verified answer directly.
   Keep standalone handle-only fills, direct pointer reads, failed-read
   fences and explicit validation with the block gate off. Do not widen
   the validator key to serve a different handle without admission.
3. **Validated data already bypasses handle fills.** Consolidate the
   private and shared policy in [ReaderCache](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/owner.rs).
   Keep transport and scope registration at the host boundary. On route
   change let old leases drain. Avoid new duplicate fills when equivalent
   same-scope storage can be retired safely. Do not flush private data
   belonging to active reads or give a client a global purge. A disk hit
   promoted to RAM can still leave a cold copy. Count both tiers.
4. **Keep exact parser inputs until proven replaceable.** They may overlap
   cached file ranges. Compare the cost of a small copy against pinning
   a large buffer containing other columns. Never retain an entire transfer
   for a short footer or share parsed metadata across principals. An exact
   funded slice requires matching authority, length, generation, parser
   input, last-pin credit and [21b parity](21b-parquet-metadata.md).
   Prefer skipping optional parsing retention under pressure.

## Today's byte limits and resize effects

Limits are ceilings. No configured capacity preallocates its payload.
Prefix extension names with `lakehouse.`. Bare kB means 1,024 bytes.
The following applies to a preloaded Linux fork unless noted.

| Control and default | What fits | When a change takes effect |
|---|---|---|
| `memory_budget` off, `memory_total_kb` 0, `memory_execution_reserve` 0.25 | Instance-wide tracked grants only. Zero total with admission on refuses positive grants | Enable at startup. Reload total and fraction from server configuration. No automatic resizing of underlying pools |
| `instance_cache_memory_kb` 512 MiB | One shared RAM ceiling across databases, scoped files and extents | Startup. Zero can leave a shared selection uncached. Changing total cannot override this cap |
| `range_cache_memory_kb` 64 MiB | Private range pool, separately per backend | Privileged session assignment. Shrink drops oldest whole files without spilling. Zero also clears the private bank and bypasses shared ranges |
| `cache_max_bytes_kb` 256 MiB | Raw block payload plus live descriptor charges in the process | Session assignment, including rollback. Trim raw LRU. Zero retires entries and bypasses validated ranges and automatic metadata reuse without clearing their independent stores |
| `parquet_metadata_cache` off | When enabled, up to 4,096 entries and floor(13% of block limit) in estimated charges | Mode change or resize below live descriptor cost retires the directory. Pins remain charged. Raw blocks can use the entire unused portion. Descriptors cannot borrow above 13% |
| `reuse_max_bytes` 67,108,864 **bytes** | Iceberg body lengths per backend, separate from the block budget | Session assignment trims LRU. Evicted or replaced bodies still held by readers keep their grants. Zero disables retention here |
| PostgreSQL `work_mem` | Per-scan staged Arrow prefix including array and slot overhead | [Captured at store creation](../../../src/backend/access/lakehouse/staged_store.c). Start funding on demand, target at least 1 MiB clipped to the cap, then double or cover the next batch. Partial funding limits further growth. Spill the suffix to a PostgreSQL temporary store |
| `range_cache_disk_kb` 4 GiB | Linux private anonymous bank, at most 32,768 spans | **Any size change, even growth, discards the bank.** Zero also bypasses shared ranges. Forgotten extents still occupy the tail until rotation or close |
| `instance_cache_dirs` empty | Automatic shared mount sizing. `none` disables shared disk alone | Owner adopts server changes on reload. A session setting cannot resize a running owner's mounts |

Assignments restore limits on RESET or rollback. They cannot restore
an evicted entry. [Registration and attachment](../../../src/backend/access/lakehouse/instance_cache.c)
and [metadata registration](../../../src/backend/access/lakehouse/fdw_plan.c)
define settings authority. See [21c routing](21c-range-payloads.md#routing-and-migration)
for the legacy interaction between the block gate, private limits and
instance selection.

[Private disk](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/spill.rs)
checks more than 1,024 free inodes and leaves the larger of 1 GiB
and 10% of bytes available at the check after the write. [Shared disk](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/segments.rs)
checks its own 1 GiB and 1,024-inode margins, charges a 14,592-byte
header per segment of up to 256 slots, and limits the index to 262,144
spans. An explicit percentage uses total mount size. Automatic sizing
takes 10% below 4 GiB, otherwise 10% bounded to 4–32 GiB. Use an
absolute disk quota on a shared volume or a volume fraction on dedicated
capacity. Do not tie either disk limit to RAM.

### Charge the right quantity

- Raw block and validator payload counts exclude key tables and allocator
  overhead. The [descriptor estimate](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/cache/descriptors.rs)
  adds input bytes, estimated parsed heap, handle-scope length where
  applicable and 2,048 bytes per entry. Footer heap uses `memory_size`,
  offset vectors use capacity, Bloom uses 64 bytes per block and supported
  column indexes use 32 times encoded input for the heap estimate.
  At 256 MiB the descriptor ceiling is 34,896,609 bytes. Actual charges,
  including retired pins, reduce raw room. The [13% study](../parquet-descriptor-study.md)
  supports a specific layout. It cannot establish a universal fraction.
- A resident range file costs 1,024 bytes plus 1,024 per uncovered
  extent plus payload. A single 1 MiB extent costs 1,050,624 bytes.
  The same payload in 256 separately retained 4 KiB extents costs
  1,311,744 bytes. The range plan first requires the entire incoming
  body plus 2,048 bytes to fit its local cap even when only one small
  gap is missing. It then prices the gaps and any new file. A smaller
  cap can therefore refuse a useful partial fill. Measure this loss
  before relaxing the guard. Recompute on self-eviction and never
  publish a plan whose final cost exceeds its funding.
- Use actual outstanding grants for pressure. A grant can fund several
  extents or unused staged capacity. A retired file stays charged through
  pending spill. Eviction counters alone cannot prove release.

### Where headroom stops today

Under [tracked admission](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/admission.rs)
let T be the tracked total in bytes, S the rounded execution reserve,
R all outstanding retention grants and E all outstanding execution grants.
Use the owner's effective values. These byte bounds apply to new positive
grants before reclaim. Replay of a live grant is a separate operation.

```text
 T = memory_total_kb * 1024           S = floor(T * memory_execution_reserve)
 P = T - S                           free = max(0, T - R - E)
 retention room = max(0, min(P - R, free))
 execution room = free if R <= P, otherwise 0
 total debt = max(0, R + E - T)       retention debt = max(0, R - P)
```

At 8 GiB and 0.25 the retention ceiling is 6 GiB. With 5 GiB retained
and 2.5 GiB executing either class can add at most 512 MiB. With 5 GiB
retained and only 1 GiB executing, raise the fraction to 0.5. Both
classes stop despite 2 GiB free until 1 GiB retention debt clears.
Execution can then use up to 3 GiB more. Doubling T at 0.25 doubles P,
but the default instance ceiling still stops at 512 MiB.

- The [host table](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/host.rs)
  costs 128 + 1,024 × 64 = 65,664 bytes before runtime indexes.
  At 991 **total** occupied slots no further retention fits. Ordinary
  execution stops at 1,023. The drain slot still needs byte credit.
  Increasing T adds no slots. A batch of tiny objects can exhaust these
  first. Count actual simultaneous receipts, including execution, by
  holder generation. A file or a hit is a poor proxy.
- The [instance service](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance.rs)
  can reclaim oldest shared resident files for an exact backend request
  refused on bytes, even for private retention. Ordinary execution can
  trigger reclaim on slot refusal too. It retries once after reclamation.
  Spillable prefix funding can offer a smaller amount without eviction.
  A backend may need credit **before** replacing its own LRU entries.
  This can evict shared data or miss an otherwise feasible replacement.
- Owner-local lookup copies, incoming publication, retained fills and
  promotion use direct funding without that reclaim retry. Expect a
  possible origin read on lookup refusal or skipped optional retention.
  Preserve mandatory checked failure (`53400`). On reload reclaim up to
  the larger debt, rounded to whole available shared resident files,
  without spilling. The owner cannot force a private release. Pins,
  unknown holders and pending work can leave debt. There is no general
  redistribution of unused local limits.

## Estimate from observations

1. **Find the safe tracked envelope.** Start with the smaller enforced
   container or host allowance available to the instance. Deduct disjoint
   peak allowances for PostgreSQL shared memory, concurrent sort and hash
   nodes per worker (including `hash_mem_multiplier`), temp buffers, other
   services, OS and file cache needs, untracked reads, clients, indices,
   allocator slack and an explicit uncertainty margin. Count already
   tracked staging once. Reconcile with peak cgroup usage and proportional
   process memory. Do not sum RSS across shared mappings or add grants
   on top of a measurement already containing them. Set T no higher
   than the remaining bytes. Revisit after concurrency or workload changes.
2. **Protect execution.** At each instant sum funded windows (256 KiB per
   tracked projected open per participant), demand beyond the unused
   window, simultaneous eager reads, both sides of owner transfers,
   outstanding replies and other execution grants. Count a subslice of
   a funded buffer once. Include paused cursors, retries, parallel opens
   and a drain path. Use coincident peaks plus measured burst allowance
   as E*. Choose a reserve fraction with floor(T × fraction) >= E*.
   If this exceeds the 0.9 fraction limit, reduce concurrency or revisit
   the envelope. A reserve protects against retention. Execution can use
   more when retention is low and competing execution can consume it.
3. **Read gauges and deltas separately.** In a permitted fork diagnostic
   use [`lakehouse.cache_memory_stats()`](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory.rs)
   in each relevant process. Take `owner.memory` once per synchronized
   snapshot for `total_bytes`, `execution_reserve_bytes`, `retention_bytes`,
   `execution_bytes`, both debt fields, `records`, `slots` and `refused`.
   A missing owner, disabled ledger, fence or change of epoch invalidates
   comparisons. `holders` lists up to 32 largest, compare `holders_total`.
   Sample `block_cache`, `parquet_retention`, `metadata_store`, `private_ranges`
   and `private_spool` locally. Include owner RAM and `cold_charged` once.
   Resident and pinned descriptors overlap. `held_bytes` weights resident
   references. Metadata `served_bytes` can include unvalidated candidates.
   Compare changes in copied, evicted, released and rejected bytes with
   final grants, validated deliveries, provider attempts and transfers.
   Between-request snapshots miss transient peaks. Require bounded peak
   instrumentation before calibrating. Restrict holder details to operators.
4. **Estimate useful demand.** Replay authorized scope and version specific
   requests in order, including misses and refused fills. Count distinct
   charged bytes touched between successive uses, clipping reuse at
   invalidation, expiry, handle end or route change. Simulate full-file
   eviction, entry limits and exact eligibility at several capacities.
   Track simultaneous active and idle holders, skew, grants per fill,
   rejected partial fits, disk hits, spill tails, validation work and copy
   cost. Compare cold, warm, churn and pressure controls with the same
   result oracle. Choose the smallest working set meeting the request
   and latency goals inside the envelope. Report uncertainty when misses,
   peaks or repeat demand are censored. A high occupancy alone provides
   no evidence for growth. No fleet estimate follows from this audit.
