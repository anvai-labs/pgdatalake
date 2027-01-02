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

1. **Whole metadata inside one backend first.** The
   [validator](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/validate.rs)
   formerly copied full bodies before checking the limit and credit.
   It now borrows the result through admission. A temporary
   [publication claim](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/store/fill.rs)
   prevents duplicate funding for the same authority and object in the
   validator and fences canceled loads. Include its transient key and
   hash slot in peak allocation measurements. The handle and validator
   still make separate funded copies. A validated hit can copy out to
   the caller and back into a handle, including on the
   [windowed path](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/validate/window.rs).
   The [existing fixture](fixtures/memory-budget/README.md) reports
   4,437 bytes in both layers for its small case. It cannot price a fleet.
2. **Test two local references to one immutable body.** Acquire once
   before allocating for retention. Link only the exact accepted result of
   that read after its current checks. A validator may replace its entry
   while a statement retains the old body. Give each index its own logical
   charge, LRU, invalidation and metadata cost. The allocation keeps one
   physical receipt through the final pin. If just one index admits,
   retain only there. If neither admits, use the verified answer directly.
   Keep standalone handle-only fills, direct pointer reads, failed-read
   fences and explicit validation with the block gate off. Do not widen
   the validator key to serve a different handle without admission.

   The test-only `local_metadata_receipts_follow_the_last_holder_in_every_order`
   [control](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance_tests.rs)
   varies the release order of a validator entry, handle and reader pin.
   For a four-byte synthetic body each index charges four bytes. The
   shipping control has two owner receipts for eight payload bytes.
   The isolated link has one for four bytes through the final drop in
   all six orders. This checks the live receipt count and charged bytes.
   It excludes allocator overhead and transient copies. The test provides
   its own admission. No adapter may link the indexes. The remaining
   [delivery gates](#delivery-gates) still apply.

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
  before relaxing the guard. [C2a](21c-range-payloads.md#c2a--pricing-a-scoped-fill)
  recomputes after self-eviction and rejects a final charge above the
  carried receipt. A cheaper fill keeps its original receipt, so measure
  outstanding grants separately from resident bytes.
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
  execution stops at 1,023. It leaves one position for drain. Different
  holder generations can have concurrent drain grants when bytes and
  slots permit. A retry for the same holder generation and size replays
  its live drain grant. Increasing T adds no slots. A batch of tiny objects can exhaust these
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

## Proposal · one total and elastic RAM targets

Keep fixed mode for existing deployments. Offer an explicit server
opt-in to elastic sizing only with functioning tracked admission and
a trusted owner. Keep all current eligibility checks and zero semantics
for this experiment. A change to routing needs its own review.
Untracked or unsupported hosts keep fixed limits. Never fall back to
untracked allocation on owner loss.

```text
 tracked T  +-------------------+---------------------------+
            | S for execution   | P maximum retention       |
            +-------------------+------------+--------------+
              execution may use free bytes   |
                                +------------+--------------+
                                | F immovable| A adjustable |
                                +------------+--------------+
                                             | demand shares
                                  +----------+----------+
                                  |                     |
                            shared ranges        private totals
                                           blocks / ranges / Iceberg
                                                 |          |
                                           active holders and pins
```

### Fixed domain budgets

**Proposed contract.** For [isolated domains](21c-range-payloads.md#domain-allowances)
reserve each share before opening any owner. Check all products, sums
and conversions. On overflow or insufficient bytes or slots, roll back
the entire reservation. Leave unused shares idle. Elastic targets,
if separately approved, would operate only inside one domain.
For each domain d reserve T bytes with N grant slots per view.

```text
  common control + sum(domain control + T[d]) <= outer bytes
  sum(N[d]) <= available grant slots per view
  T[d] > 0       0 <= S[d] <= T[d]       N[d] >= 1
```

Count each fixed allocation once, including outer bookkeeping, owner
state, preallocated indexes and [both tables](21c-range-payloads.md#host-records-and-fixed-costs)
where allocated. Deduct any outer records from available slots first.
T covers variable grants, including retained metadata, staged
capacity, copies and comparison work. S reserves execution
bytes within T. Check logical and physical demand separately against
the same byte allowance T and record count N. Keep savings unspent.
The model sets no operator defaults or process memory bound.

For a proportional policy subtract fixed control costs in bytes first.
Allocate the remaining grant budget by approved domain fractions
whose sum is at most one. Round down, keep any residue unassigned
and recompute only at a coordinated resize. Derive each execution
reserve from its domain limit using the configured reserve fraction.
Keep absolute safety caps, slot counts and minimum mandatory work
sizes explicit. If they cannot fit, refuse the configuration or work.
Never vary another domain's allowance with current occupancy.

Apply the [byte limits](#where-headroom-stops-today) with each domain's
T, S, retention and execution. Count all occupied records against its
[slot ceilings](#host-retry-and-drain-capacity), including pending
refunds. Preserve ordinary execution headroom and the last drain slot.
Drain still needs execution bytes. A prefix offer books nothing. An
exact request eligible for reclaim may [sweep](#evicting-against-both-deficits)
only its own domain's reclaimable owner files. Retry once after
settled releases cover both deficits. Another local pool's held
grant stays charged.

Resize T and S together within the reserved share. Keep N and control
costs fixed. Block new grants while in debt, permit valid replay and
release, and keep pins and unknown holders charged. Drain before
reassigning a share or changing its slot layout.

For qualification require peak and final bytes and records by class,
debt, victims and refunds per domain. Compare offers, whole-batch
spill boundaries and conditional requests with the private control.

**Linux fixture only.** [C2ac and C2ad](21d-payload-tests.md#remaining-cache-checks)
use one 16-slot [host table](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/host.rs)
per socket owner. The preflight counts `2 * table_bytes(16)` or
2,304 bytes plus both fixed grant limits. Fresh retention requires
fewer than 14 occupied records, ordinary execution fewer than 15
and drain fewer than 16, subject to byte limits. The check excludes runtime
indexes, allocator costs and other process memory. It exercises no
live resize or production protocol change. See the
[delivery tracker](06o-portable-advice.md#cache-delivery-tracker)
for the timing hold and open exit audit.

**Status across domains.** A free-byte snapshot cannot explain a
record shortage or hide past activity. In the [A9 socket control](21d-payload-tests.md#a9-independent-reader-controls)
one occupied record cuts fresh one-byte retention admissions from
14 to 13 with bytes to spare. Eviction restores that slot while
the release counter retains the full 2,052-byte charge. Check both
current limits and cumulative deltas per domain. Restrict aggregate
and holder views to authorized operators. Verify SQL visibility in C3.

### Compute targets without stranding memory

Apply the following target and borrowing rules within one pressure
domain. Idle credit stays in that domain. Use P as defined above.
F counts outstanding retention that cannot
participate in redistribution. Include pinned and retired allocations,
pending spill, nonparticipating stores, committed staging and unknown
holders once. Never subtract a configured maximum or count a pinned
subset twice. Keep outstanding reclaimable residents in the adjustable
set. Include both logical and actual constraints from [21c](21c-range-payloads.md#funding-and-fairness)
if that separate experiment ever runs. Use independent prices for
decisions. Savings from equality must never fund a different decision.

For each participating class estimate reusable bytes d[i] over the next
observation interval, **including reclaimable residents** and eligible
repeat misses. Exclude bytes already in F. Clip each holder's estimate
to its hard ceiling less its own fixed usage, floored at zero, before
aggregating. Apply parent constraints too. Use bounded samples from
the previous complete interval with an explicit error range. Bound
samples per authorized scope and decay inactive demand. Include refused
requests in shadow to avoid learning only from winners. Reject stale,
incomplete or untrusted samples for automatic growth.

```text
 A = max(0, P - F)                   D = sum(d[i])
 target[i] = d[i]                    when D <= A (including D = 0)
           = floor(A * d[i] / D)     otherwise, using wide arithmetic
```

Targets describe the **total reclaimable working set** per class.
A target is neither reserved space nor permission to allocate. Idle
shares and rounding remainders stay available. Split each private total
again across eligible holders by the same rule inside the host's
fairness limits. Account for multiple backends of the same principal
together before dividing its share. Opening sessions must not multiply
a quota. Never give every backend a fraction of the whole machine.
Keep descriptors inside the block parent. Initially retain the 13%
guard. Test a borrowable descriptor target separately against parser
heap error, raw hit rate and pinned input costs before lifting it.

**Worked example.** With fraction 0.25, F = 1 GiB and demand of
8, 4, 2 and 2 GiB respectively after clipping, no lower safety cap
and no extra execution pressure, the [offline arithmetic](fixtures/range-payloads/sizing.rs)
gives the following targets. These are hypothetical simultaneous demands.

| T | P | A | Instance ranges | All blocks incl. descriptors | All private ranges | All Iceberg |
|---|---|---|---|---|---|---|
| 8 GiB | 6 GiB | 5 GiB | 2,560 MiB | 1,280 MiB | 640 MiB | 640 MiB |
| 16 GiB | 12 GiB | 11 GiB | 5,632 MiB | 2,816 MiB | 1,408 MiB | 1,408 MiB |

With only 8 GiB of shared demand on the smaller system, shared can
target 5 GiB. An explicit shared maximum of 512 MiB instead clips that
demand to 512 MiB and leaves the rest available elsewhere. Even with
over 5 GiB of byte room, 330 modeled files at three receipts each
plus one execution receipt leave zero retention slots. Measure the
slot distribution before separately proposing larger tables or bounded
group receipts. Grouping delays release until the final member exits.

### Grow, borrow and shrink

1. Apply a validated total and reserve together at one generation. On
   reload or material demand change recompute targets. Publish bounds,
   source, epoch, actual use, borrowed bytes and reason for refusal to
   privileged diagnostics. Retain the last safe policy on missing
   demand evidence, applying any tighter safety limits immediately.
   Bootstrap with bounded trial fills under the existing fixed limits.
   Require two complete windows of change beyond estimation error and
   a complete useful entry before shifting shares for demand alone.
2. Let a new or busy class borrow genuinely free room even at zero
   predicted demand. Admit only a complete eligible plan within
   operator, domain, principal, local safety, byte and slot limits.
   Zero hard cap stays disabled. A minimum useful fill is a test for
   feasibility, never a guaranteed floor. Reject oversize entries
   without flushing smaller useful ones. Bound trials and frequency
   per principal to resist churn and large one-use scans.
3. On pressure first trim the requesting holder's replaceable entries,
   then ask borrowers above target for voluntary surrender at safe
   points. Within each class prefer oldest eligible victims. Protect
   pinned work and active leases. Bound work per attempt and rotate
   among holders. Never wait for a backend while holding an owner lock
   or servicing its blocking request. Count actual releases of both
   bytes and slots before retry. Defer an optional fill if a borrower
   is idle. A request to shrink does not free a receipt.
4. On shrink freeze growth through any debt. Keep the existing refusal
   and drain rules. Confirm settlement, retain unknown generations,
   recheck totals and recover from the authoritative ledger after restart.
   Never revoke active buffers by timeout. Rebuild demand observations
   cold. On rollback stop borrowing, retire excess safely and restore
   fixed limits and the original routes. Avoid mass reallocation.
5. Begin within one approved trust and fairness domain. Pressure and
   changing targets can disclose another tenant's work. Require separate
   partitions or keep fixed mode across incompatible domains. Compare
   denied traffic, grants, evictions, provider activity and latency
   against fixed controls before considering wider use.

## Naming and units under review

These are possible **future** names, unavailable for SET today.
Minimize migration by changing a name only alongside a reviewed change
in meaning or a demonstrated ambiguity. Publish computed targets as
read-only diagnostics. Avoid separate byte and percentage knobs for
the same boundary.

| Current setting or policy | Proposed treatment | Reason |
|---|---|---|
| `memory_budget` | One startup selector `memory_admission` with off, fixed and elastic | Preserve startup authority and off behavior. A single selector prevents contradictory admission and sizing modes |
| `memory_total_kb` | Keep absolute kB | The host owns the approved envelope. Avoid fractions of ambiguous host or container RAM |
| `memory_execution_reserve` | `execution_reserve_fraction`, keep 0–0.9 and show effective bytes | Scales with T. Recheck E* on shrink. Fixed windows, record counts, headers, pin and allocator costs stay in their native units |
| `cache_max_bytes_kb` | `block_cache_kb` after separating the legacy gate | Mixed unit suffix obscures the block parent. Keep one limit including local descriptors |
| `parquet_metadata_cache` | `parquet_descriptor_cache` | This selects parsed structures and proof inputs. Keep it independent of Iceberg validation and expose its derived byte allowance |
| `reuse_max_bytes` | `iceberg_metadata_cache_bytes` | Retain exact bytes and per-backend scope. Do not round an existing small cap up to kB |
| `range_cache_memory_kb`, `instance_cache_memory_kb` | `private_range_cache_kb`, `shared_range_cache_kb` | In elastic mode each explicit RAM value is a hard override. System defaults become derived targets only on opt-in |
| `instance_cache` | Separately consider `range_cache_scope` with off, private, instance | A route should not require positive private disk to request shared RAM. Keep unavailable shared service a bypass. No implicit private copy |
| `range_cache_disk_kb`, `instance_cache_dirs` | `private_range_spill_kb`, `shared_range_spill_dirs` | Keep private per-process quotas absolute and aggregate them in capacity planning. Shared volumes support absolute or mount-relative limits. Preserve empty and `none` |
| `reuse_scope`, `reuse_metadata`, `catalog_config_ttl_sec`, `catalog_table_ttl_sec`, `metadata_validation_ttl_sec`, `parquet_validation_ttl_sec` | Keep policy enums and explicit seconds | Authorization and freshness require separate decisions. Pressure must never relax them |
| `range_validation_prefix`, `manifest_validation_concurrency`, `range_prefetch_concurrency`, `parquet_range_gap_bytes`, `parquet_whole_group_threshold_bps` | Keep probe, count, byte and coverage units | Inputs to peak execution and request estimates. Reprice any change independently of T |
| `validation_age_shadow`, `validation_age_stats`, delivery and memory reports | Keep observation separate | A measurement switch cannot select a serving policy or change limits |

For **all** elastic RAM controls distinguish an explicitly configured
value equal to the old default from an untouched default. Track source
through reload, session overrides, RESET and rollback. Preserve any
stricter administrator bound. A session can request less, never raise
the server's safety ceiling. Keep implementation maxima and checked unit
conversion. Reject ambiguous migration rather than infer intent from a
number. Do not introduce a second writable alias. Follow the
[configuration and ACL rehearsal](21c-range-payloads.md#routing-and-migration)
including former zero combinations and preload-only fallback. Make
every route or authority change a separate opt-in.

### Isolated receipt evidence

**2026-12-30.** The [test ledgers](21d-payload-tests.md#multi-extent-controls)
exercise the Reader's execution reserve, record limit and shrink debt.
The [linked example](21d-payload-tests.md#linked-ram-controls) retains
two scoped four-byte fills at 4,104 logical bytes and 4,100 modeled
physical bytes. The difference is one four-byte payload. Each scoped
file and extent still costs 1,024. With both staged copies and the
comparison allowance, the logical book must first cover 4,108 bytes
and seven records, plus a slot for execution. No admission can spend
the four bytes saved.

The [test owner](21c-range-payloads.md#expiry-and-copy-ownership)
now separates three kinds of capacity. These are independent controls
for comparison, not additive operator settings.

| Charge | Basis | Resize |
|---|---|---|
| Fixed control allowance | Inline owner including 256 synthetic grant slots, fence mutex and contents, up to 256 LRU bytes, one binding and one copy header per configured slot | Check the byte floor at construction. Keep this allowance fixed during the trace |
| Retention | Full scoped debit and a separate physical ledger of retained bodies and modeled metadata | Both follow the fixture target. Shrink preserves debt |
| Active copies | One simultaneous slot plus the destination length and one payload reference and range per intersected extent | A separate execution book follows the fixture target. A test may narrow it independently. Refuse extra work until sufficient credit returns |

On a 64-bit build with a 24-byte part, a four-byte copy across two
extents requires 52 dynamic bytes. Two such copies require 104 even
when all source bytes alias. The test derives the size from the compiled
type and verifies both vector capacities. The fixed floor counts the
layout of selected objects, including a conservative header allowance
for every possible copy. It excludes allocator rounding, reference
counts, tree nodes, ledger internals and caller buffers after handoff.
The books model separate limits. Satisfying each individually cannot
establish that one process or host has room for their sum.

### Combined admission control

In a second [copy trace](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/copies.rs),
use one total T and the same reservation count in each of two views.
The logical ledger preserves the per-scope cost of independent retention.
The physical ledger tracks actual backing lifetimes with modeled metadata.
A copy must fit as execution in **both** views before allocating either
vector. These are parallel checks on one demand. Never sum their totals.
During [delayed physical batches](21d-payload-tests.md#delayed-physical-batches)
include held scoped debits in the logical totals through explicit
reconciliation. The separate copy book is absent in this trace. The independent slot
limit and fixed control allowance still apply.

```text
                 read n bytes from k extents
                            |
               n + k * size_of(part) bytes
                            |
            +---------------+---------------+
            |                               |
   logical T - scoped R - E       physical T - backing R - E
            |                               |
       require credit in both, including free records
                            |
                 allocate, pin and copy
```

Both views apply the [existing debt rules](#where-headroom-stops-today)
with a synthetic percentage. Resize recomputes the reserve as
`floor(T * percent / 100)` with a widened product. For example,
at 25% a target of 5,472 bytes allows 4,104 in retention. Shrinking
to 5,468 lowers that ceiling to 4,101. The three-byte debt stops
even a one-byte read requiring a new copy, despite idle bytes.
A previously funded copy may still complete with valid authority.
The test values illustrate rounding and debt. They propose no new
defaults. [C2e](21c-range-payloads.md#host-records-and-fixed-costs)
applies host record limits during admission in the test owner.

### Capacity through eviction

**2026-12-30 · C2f.** The [live allocation count](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/footprint.rs)
starts with directory entries **and** held copy parts. Count each
scoped payload once by its live allocation, then each distinct backing
once, including any reached only through a pin. Each pin still needs
its own part and destination capacities. A census of just the directory
can report zero while two copies still refer to eight payload bytes.

```text
       9 scopes, 16 bytes each, fanout bound 8
       1  2  3  4  5  6  7  8     9       scoped payloads
       |  |  |  |  |  |  |  |     |
       +--+--+--+--+--+--+--+     |
                |                 |
             16 bytes          16 bytes   distinct bodies
       nine private outputs and nine part vectors
```

With 24-byte parts, 37 slots and a 25% reserve on 32,768 bytes,
the settled example gives these costs. The metadata tariff models
nine files and nine extents. All sizes are bytes.

| View | Payload | Metadata | Copy vectors | Total | Records |
|---|---:|---:|---:|---:|---:|
| Logical, either arm | 144 | 18,432 | 360 | 18,936 | 36 |
| Physical, independent | 144 | 18,432 | 360 | 18,936 | 36 |
| Physical, linked | 32 | 18,432 | 360 | 18,824 | 29 |

The difference is 112 payload bytes. Each scope supplied its own input.
At eight scopes with eight pins, 32 records are occupied and retention
stops at 34. Staging the ninth complete fill takes four more logical
records including comparison. Releasing one copy still falls short.
Releasing two lets the fill proceed. A larger byte target alone cannot
help. After publication the temporary comparison record retires.

**Fixed allowance.** Extent metadata can retire before the wrappers
that own the scoped and physical receipts. For S slots, C2f adds
`S * (size_of(Payload) + size_of(Body))` to the hosted test floor
in addition to both table buffers. Each live wrapper owns a record
in the corresponding view. A shared body counts once. This is a
conservative bound for the fixture, independent of the percentage
reserve. It leaves the variable byte target unchanged and creates no
operator setting. Exclude these layouts from any separate estimate
for index nodes. Measure actual allocator, reference-count, map,
recovery scratch and concurrent receiver costs before choosing a
production floor. The totals above exclude the fixed allowance.

The [Linux owner test](21d-payload-tests.md#linux-owner-and-peer-exit)
uses a different budget. A four-byte hit sends a fifth byte for the
tier. Removing the tag leaves the reply vector at five bytes of
capacity. The fixture explicitly reserves those five before lookup.
At refill, 2,052 bytes for the entry plus five for the client and
four for the owner's copy fit exactly in 2,061 bytes. This is an
isolated overlap check. Price framing and spare capacity for each
transport during sizing. An existing read window can already cover
that cost, so check available credit before adding another charge.

**C2g · interrupted upload.** The [partitioned socket test](21d-payload-tests.md#in-flight-owner-loss-and-upload-interruption)
funds a second extent in the same file. One file header suffices.
The four transit bytes overlap the new retention charge until the
owner settles the request. A lost reply alone frees no retained bytes.

```text
  prior entry   next extent   peer credit   upload   peak bytes
     2,052    +    1,028    +      5      +    4   =   3,089
```

Holding one extra byte denies retention at that limit. Sending a
partial body instead leaves 2,057 bytes after settlement without
the extra byte held. Compare the peak with simultaneous allocations,
even if the final steady state fits. The synthetic cancellation signal
and process checkpoint belong to the test driver. Neither estimate
includes those allocations or sets a production default.

### Choosing an extent index

**2026-12-30 · C2h decision.** Keep `BTreeMap` as the ordered index.
Its stable interface gives us the predecessor and ordered walk needed
for partially covered reads. The standard library hides node capacity.
Counting live entries gives a lower bound, insufficient evidence to
lower the existing 1,024-byte charge or to choose a new setting.

```text
  1  permissions, immutable pin, scoped budget       owner
  2  verify overlaps, find disjoint gaps             range logic
                            |
  3  floor / walk starts / add gap / retire exact start
                     |                       |
            BTreeMap (baseline)       sorted vector (control)
                     |                       |
  4  compare ordered bytes, holes and retired holders
  5  measure capacity, movement, scratch and refunds separately
```

The [test-only range interface](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/index.rs)
accepts verified disjoint gaps. Keep invalidation, equality, receipts
and the existing gap iterator with the caller. The owner uses the
standard tree. The control reserves a vector for a fixed number of
`(offset, extent)` pairs before use. Compare the same funded layouts
through out-of-order insertion, duplicates, retirement with an
outstanding holder and reuse of a slot. Check every nonempty interval
in a 16-byte file at each checkpoint against a flat byte array.
Refuse a one-byte-short allocation budget, overflow and insertion
past capacity. Dropping a refused extent returns its charges.

| Choice | Known cost | Evidence still needed |
|---|---|---|
| Standard tree | Occupied key and value layouts, logarithmic search | Bound node growth and split peaks under pressure, including allocator overhead |
| Fixed sorted vector | Reserved capacity times pair size, binary search, linear shifts | Sparse waste, mutation cost and safe growth under a shared limit |
| Custom paged tree | An arena could charge whole pages before use | Funded splits, merges, failure rollback, reclamation, fragmentation and sustained benefit over both controls |

The vector cap is local to the counterfactual. Do not make it a
per-file operator knob. Consider a custom tree only if instrumented
evidence shows that index cost or failure to bound allocation blocks
the existing implementation. Require differential testing under
mutation, cancellation and pressure before changing the serving path.

### Accounting for occupied entries

The [directory census](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/index_cost.rs)
counts occupied keys and inline values once, including unpublished
gaps. It excludes pointees and allocator slack. Compare the result
with the metadata debit already in each book. Never add that debit
twice or add logical and physical views together.

```text
                                      files   extents   retired   charged
  1  existing directory                 16       23         0         39
  2  stage eight gaps, then publish     16       31         0         47
  3  unlink one file with a pin         15       15        17         47
  4  remove all peers                    0        0        47         47
  5  settle delayed metadata             0        0         0          0
```

Peak metadata is 47 × 1,024 = 48,128 bytes per view in this trace.
Sixteen body bytes remain pinned after the metadata refunds.
The [hosted test allowance](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/funding.rs)
also counts three distinct mutex-protected states for logical,
physical and pin tracking. For S record slots add
`3 × (size_of(Mutex<State>) + S × (size_of(ReservationId) + size_of(Grant)))`.
The physical book's logical partner aliases the first state. This
fixture allowance prices trace records, including delayed refunds.
It scales with slots independently of variable retained bytes.
It excludes allocation headers, spare node capacity, transient
recovery indexes and the host's real pin ledger. It cannot establish
a process memory ceiling.

### Requested heap bytes

**2026-12-31 · C2i, test only.** One flat charge per file and per
extent can miss a singleton and overprice dense coverage. Keep the
current settings and standard tree while testing funding. A booked
balance alone cannot bound allocated memory.

The Linux host unit-test [probe](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/ffi.rs)
forwards to Rust's system allocator and counts successful layout
requests on the measuring thread. Peak counts simultaneous requested
bytes. Live counts those still outstanding at return. A successful
resize replaces the old layout in one step. Each window must own
every allocation it frees. Do not transfer allocations across threads.
Exclude stack, pre-existing storage, allocator headers, rounding,
fragmentation, transient copies inside realloc and process RSS.
Compiler optimizations can change requests. These samples used
x86-64 Linux, Rust 1.100.0 and the unoptimized test profile. From
the core workspace run

```sh
cargo test --offline --locked -p pgdatalake-core --lib -- \
  allocation_probe_tests node_cost private_index_cost recovery_cost --nocapture
```

**Index shape.** Insert one-byte extents in increasing order.
The [private index](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/private_index_cost.rs)
measures actual insert and trim, including body copies, two-byte
version tags, recency, gap planning and synthetic reservation IDs.
Begin after pool creation. The [experimental directory](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/node_cost.rs)
isolates just the two trees. It moves already funded values into
fresh maps. Exclude payloads, receipt books and staging vectors
from that window. Compare each column only to its own debit.

| Files × extents each | Private debit incl. bodies | Private live / peak | Experimental metadata debit | Experimental nodes live / peak |
|---|---:|---:|---:|---:|
| 1 × 1 | 2,049 | 2,129 / 2,161 | 2,048 | 3,648 / 3,648 |
| 1 × 16 | 17,424 | 2,896 / 2,960 | 17,408 | 5,008 / 5,008 |
| 16 × 1 | 32,784 | 10,960 / 10,992 | 32,768 | 19,256 / 19,256 |
| 16 × 1 then remove all | 0 | 1,920 / 10,992 | 0 after settlement | 3,016 / 19,256 |

Private shrink leaves empty indexes and a list of IDs awaiting
return. The experimental trace holds the removed values outside the
trees until settlement. Its empty outer root survives that release.
For one experimental entry, occupied keys and values account for
only 329 of 3,648 requested bytes. Adding that lower bound to node
bytes would count the inline values twice.

**Reattachment.** The [host test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/recovery_cost.rs)
starts with the mapped-table layout already allocated in a vector.
Rebuild normalized records, free slots and indexes via `Host::attach_with`.
For filled tables use one byte per distinct backend, including a
drain record, then shrink the budget to one byte. Unknown holders
retain their credit. Confirmed exits release all of it. The full
table still has to be read and checked in either case.

Observed live / peak heap bytes over 16 separate test processes.
Ranges show observed minima and maxima. Randomized map traversal
can change tree shape. Table bytes are separate.

| Slots | Table | Empty | Full, unresolved | Full, confirmed gone |
|---:|---:|---:|---:|---:|
| 8 | 640 | 64 / 1,110 | 2,440 / 3,486 | 2,504 / 3,550 |
| 64 | 4,224 | 512 / 5,142 | 19,392–20,304 / 24,512–25,424 | 16,616 / 24,216–25,064 |
| 1,024 | 65,664 | 8,192 / 74,262 | 311,616–316,920 / 409,920–415,224 | 258,536 / 409,464–414,216 |

**Sizing consequence.** Reserve table bytes once per table from
its slot count. Account for surviving index capacity per owner
even after shrinking retention. Reserve recovery headroom for the
increment above surviving capacity during attach. Never sum live
and peak for the same allocation window. Before dividing discretionary
RAM by policy weights, test a bound for overlapping lifetimes.

```text
  total RAM budget
    |-- fixed tables and per-owner floors
    |-- peak concurrent recovery and mandatory work above those floors
    +-- available RAM -> elastic retention targets -> actual funded growth
                                                       |
                       confirmed capacity release <----+-- shrink
```

Test empty roots, node splits, sparse churn and failed growth under
one combined limit before adopting a formula. Keep the estimates
out of operator defaults. Neither a larger flat debit nor a custom
tree follows from these observations alone.

### Growth between steady states

**2026-12-31 · C2j, isolated.** The [tree replay](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/tree_churn.rs)
uses the same 128 funded one-byte extents in both schedules. Insert
in increasing order, remove half, restore in increasing order, then
remove all and drop the empty tree. Park values outside the tree
until the last sample. Their receipts stay live. Measure only the
inner tree with [the same Linux observer](#requested-heap-bytes).
Each checkpoint reads live bytes and the cumulative peak without
resetting the window.

| Removed keys | First 128 | 64 left | Same 128 restored | Empty | Dropped | Adds with no allocation |
|---|---:|---:|---:|---:|---:|---:|
| First 64 | 13,560 | 6,416 | 14,192 | 632 | 0 | 164 / 192 |
| Even offsets | 13,560 | 6,416 | 12,928 | 632 | 0 | 166 / 192 |

On x86-64 Linux with Rust 1.100.0, inserting key 88 grew live
layouts by 2,088 bytes across three requests. A 1,024-byte debit
cannot bound a single insertion. Both schedules still had ample
aggregate metadata credit for the inner tree. The restored layouts
differed by 1,264 bytes at identical occupancy. Count capacity
through removal and splits. A high-water mark alone can hide later
requests. No allocation rate or latency inference follows.

### Bounded record checks before recovery

**2026-12-31 · C2k, Linux test only.** A read-only [record scan](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/recovery_cost/bounded.rs)
isolates one part of recovery. Start with a stable image in the
current format. The host remains responsible for header validation,
exclusive ownership, epoch, fencing, liveness and publication.
The test never uses a successful scan to grant access or serve data.

```text
  1  check slot count S and exact table length
  2  reserve S × size_of(Record) in a separate admission ledger
                 | denied -> leave image untouched
  3  allocate one fixed vector -> read effective rows at commit
  4  check sizes, identifier range, total overflow and execution room
  5  sort in place by (holder, generation, key) -> reject duplicates
  6  sort the same rows by reservation ID      -> reject duplicates
  7  drop scratch -> return credit -> compare with host on a copy
```

Reuse the Reader's actual `Record::read` interpretation of published
and interrupted changes. Bound the vector to one row per slot,
including drain. The two sorts avoid allocating either lookup map.
The caller supplies the table. Each successful allocation must have
one requested layout at the reserved size and zero live scratch on
return, including malformed-record refusals. At 64 bytes per record on the
sampled x86-64 Linux build, the largest scratch request is 65,536
bytes. Reserving a ninth record against an eight-row allowance
raises the observed layout from 512 to 576 bytes. Deny one byte short.
The probe excludes the external ledger, stack, image and oracle.

Compare record count and retention and execution bytes with a
same-epoch attach before any owner cleanup. Exercise empty, full
and partially released images at 1, 8, 64 and 1,024 slots. Include
pending reserve and release at both edges, repeated backend IDs with
distinct generations, duplicate identities, overflow, invalid state
and retention occupying every slot. The bounded check is O(S log S)
and leaves no persistent index. It does not bound the host's own
maps or replace its mutation, replay or fencing protocol.

Test live rollback separately from the two publication images.
For each single-row transition, take the published checkpoint and
restore only the previous header commit sequence on a copy. Require
the pending sequence to equal the published marker and exceed the
restored marker. Check balances independently of the shared decoder.
The nine-byte reservation takes effect only at publication, and the
release leaves those nine bytes booked until its own publication.
The live interrupt hook instead clears the pending marker.

### Fixed capacity under the same churn

**2026-12-31 · C2k.** Repeat both [tree schedules](#growth-between-steady-states)
using a [sorted vector](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/index/churn.rs)
with 128 funded slots. Stage the payloads and reference tree
separately. Fund the backing layout before construction. Check for
a duplicate or a full vector before taking ownership of a staged
value. On both initial fill and refill, refusal at the 129th key
must leave the value with the caller and preserve every lookup.

| Checkpoint | Tree, contiguous removals | Tree, even removals | Fixed vector, either |
|---|---:|---:|---:|
| 128 inserted | 13,560 | 13,560 | 7,168 |
| 64 remaining | 6,416 | 6,416 | 7,168 |
| 128 restored | 14,192 | 12,928 | 7,168 |
| 0 remaining | 632 | 632 | 7,168 |

These are requested layout bytes in the Linux test build. Each
vector requested 128 × 56 bytes once. Subsequent mutations and
lookups issued zero allocation requests. Compare all 129 predecessor
positions and all 8,385 nonempty intervals in a 129-byte file with
the tree after each phase. Keep the capacity charge until the
backing drops, even after returning all payload receipts.

Use this as a bounded baseline. A fixed vector pays for unused slots,
moves entries and needs explicit replacement to grow. The tree still
serves live reads. No new operator limit, workload timing or production
adoption follows from this trace.

From the Reader workspace on Linux run the C2k controls with

```sh
cargo test --locked --offline -p pgdatalake-core --lib -- \
  index::churn recovery_cost::bounded combined_recovery::contenders --nocapture
```

### Persistent lookups within one grant

**2026-12-31 · C2l, Linux test only.** The
[lookup experiment](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/recovery_cost/bounded/lookup.rs)
keeps the decoded slot array from the record check. Each of two
sorted indexes stores slot numbers. The free queue holds the same
type of number. Fund all three at full capacity so that neither
growing the live set nor releasing every grant needs more memory.

```text
1  Check table length and slot count S (1..1024 in this test).
2  Reserve S * (sizeof(Record) + 3 * sizeof(usize)) as execution.
   |
   +-- refused -> no backing allocation
   |
3  Decode once into rows[S] in table order
   |     ^                   ^
   |     |                   |
   |   by ID[S]            by replay key[S]
   |   sorted slots        holder + generation + request
   +-- free[S] -> FIFO of empty and released slots
   |
4  Reject duplicate identities, drop all storage and refund on error.
5  While live, update both sorted lists and the queue in place.
6  Drop all four buffers -> await acknowledgement -> return credit.
```

On the sampled x86-64 Linux build the record occupies 64 bytes
and each slot number occupies eight. Four allocation requests give
the following peak and live layout bytes, independent of occupancy.

| Slots | Rows | Two indexes | Queue | Total |
|---:|---:|---:|---:|---:|
| 8 | 512 | 128 | 64 | 704 |
| 64 | 4,096 | 1,024 | 512 | 5,632 |
| 1,024 | 65,536 | 16,384 | 8,192 | 90,112 |

This is a fixed cost **per live table of a given size**. Derive it
from the slot count and build layout, before dividing the remaining
RAM among caches. The C2k scratch vector is the row storage here.
Adding it again would double count it. Two simultaneous instances
need two grants even if both are empty. The input image, external
admission ledger, stack, allocator overhead and host oracle are outside
this measurement. The totals cannot be compared directly with the
whole-host peaks above.

Building the indexes costs O(S log S). Lookup is O(log S), and
insertion and removal can shift O(S) offsets. A full queue of free
slots still costs the full grant. The fixed design trades sparse
memory and movement for predictable capacity. Keep the production
maps and tree. No latency result, operator knob or live host bound
follows from this test.

### Balances and liveness within the lookup grant

**2026-12-31 · C2m, Linux test only.** The C2l lookup already
holds every booked row by reservation ID. Keep the two byte totals
and the number of retention rows with it. The same checked addition
serves decode and insertion. Reject zero bytes, combined overflow
and retention consuming the drain before changing counters or indexes.
Use the booked row for release. A limit change leaves the rows intact.

```text
  total debt     = max(0, retention + execution - total limit)
  retention debt = max(0, retention - (total limit - execution reserve))
```

These can describe the same bytes. Never add them together. A
[control](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/recovery_cost/bounded/lookup/balances.rs)
restores six reservations through the existing admission ledger,
which requests additional heap storage. The test representation
reuses the four C2l buffers. Its counters add fixed inline state.
The measured heap layouts stay at 88 bytes per slot on the sampled
x86-64 Linux build.

The [liveness pass](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/recovery_cost/bounded/lookup/settle.rs)
runs after the host decides who may take over. The replay index
orders slots by holder, generation and key. Walk adjacent groups
once, skipping the current owner. A prior owner and a backend with
the same generation are separate observations. Keep live and unknown
groups. Stage only confirmed exits.

```text
1  S slots = F free + B booked
   free queue   | existing F |         B spare         |
2  probe groups | existing F | G confirmed | B-G spare |
                             |
   probe error  +------------+ truncate back to F
   success                   v
3  clear G rows, subtract balances, keep F+G free
4  compact both sorted indexes in place, preserving survivor order
```

Each booked slot occurs once. Even if every holder is gone, F+G
cannot exceed S. The sweep visits O(S) entries with constant extra
state and no new heap request for the recorded probes. Keep the
whole layout charged until its own acknowledgement. See the
[takeover controls](21d-payload-tests.md#takeover-balances-and-probe-failure).

This models booked balances and an in-memory sweep. The outer
admission ledger funding the buffers is separate. The production
ledger still owns admission, identifiers, epochs and recovery freezes.
Its maps, real process probes, store ordering and durable restart are
outside this bound. Keep the current host and operator settings.

### Confirmation flags in spare slots

**2026-12-31 · C2n, Linux test only.** The
[admission shadow](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/recovery_cost/bounded/lookup/admission.rs)
compares fresh ledger decisions after the host has resolved a replay
key. Epoch, freeze, limits, current owner and next identifier are
inline state. Open on a validated image and use the stored next ID.
Never derive it from surviving records. The host can consume an ID
before it publishes a grant.

For S slots, F free and B booked, the C2l queue has B unused entries.
The C2m exit sweep and the confirmation pass take exclusive turns.
They can reuse the same storage.

```text
  start    | F queued slots | B unused entries    |
  freeze   | F queued slots | B flags, all zero   |
                            | one per ID position |
  receipt  -> find ID -> match backend generation -> mark 1
  check    -> every backend marked? owner rows need no receipt
  restore  | F queued slots | B unused entries    |
              incomplete -> stay frozen, discard all flags
              complete   -> admit again under the current limits
```

Duplicates and irrelevant confirmations need no extra workspace.
For C supplied confirmations, lookup and verification take
O(C log(B + 1) + B) work for a nonempty book. The caller owns the
confirmation slice and must bound its input independently. The
[freeze cases](21d-payload-tests.md#admission-and-recovery-freezes)
exercise more confirmations than slots. No new heap request occurs
during the measured shadow decisions. The production confirmation
path currently builds a separate ordered set. These results exclude
that implementation, the outer funding ledger, image, caller storage
and host-specific policy. Keep the serving ledger unchanged.

### Host retry and drain capacity

**2026-12-31 · C2o, Linux test only.** The
[host decision model](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/recovery_cost/bounded/lookup/admission/routing.rs)
starts with a validated, attached, unfenced book. Keep the epoch
check ahead of the key search. A matching retry can recover an ID
even under shrink debt. It does not pay for another buffer.

```text
  1  current epoch? ---- no --> stale
           |
  2  find (holder, generation, key) in the sorted slot index
           | hit ------------------> check shape, return ID or mismatch
           | miss
  3  count all booked records B against the request ceiling
           | full -----------------> refuse
           | room
  4  apply C2n ledger limits and issue a fresh ID if admitted
```

For S positive slots, reserve one record for drain and leave
E = min(S - 1, clamp(floor(S / 16), 1, 32)) for ordinary execution
ahead of retention. Apply these ceilings to B across **all** classes.

| Fresh request | Require | What still constrains it |
|---|---|---|
| Retention | B < S - 1 - E | Total bytes and execution reserve |
| Ordinary execution | B < S - 1 | Total bytes and outstanding retention debt |
| Drain | B < S | Same byte checks as execution |

One slot admits only drain. With 32 slots the ceilings are 29, 31
and 32 records. The last record guarantees no bytes. Adjusting a
byte limit leaves S fixed. The extra decision needs no new index,
queue or operator setting. A replay searches O(log(B + 1)) positions
for a nonempty book. A fresh insert can still shift O(B) positions.

The [differential cases](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/recovery_cost/bounded/lookup/admission/routing/parity.rs)
check 1, 2, 3, 31, 32 and 1,024 slots, PID reuse, replay after shrink
and the next ID after release. They measure zero heap allocations
inside the shadow decisions. Host counters, fencing, publication and
the outer funding ledger are outside that measurement.

Ordinary replay compares class and byte count. Drain checks size
alone at the reserved key `u32::MAX`. A direct ordinary reservation
using that key can make a same-size drain return a retention ID.
[Owner key allocation](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/host.rs)
skips it and the [instance sequence](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance.rs)
stops before issuing it. Keep this collision as a negative control.
Require distinct key domains at admission before adopting the model.
Run `cargo test -p pgdatalake-core --lib admission::routing` on Linux.

### Ordinary keys and drain replay after restart

**2026-12-31 · C2p, Linux test only.** Keep the C2o parity check as
the baseline. Its [stricter counterpart](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/recovery_cost/bounded/lookup/admission/routing/separation.rs)
takes exclusive control of the bounded book and remembers the validated
next ID at entry, one fixed `u64` per book. Preserve the same indexes.
Check the epoch first. Reserve `u32::MAX` exclusively for drain.

```text
 current epoch
    +-- ordinary with reserved key ------------------> mismatch
    +-- ordinary with other key ---------------------> usual checks
    +-- drain
         +-- no row -----------------> ordinary byte limits, drain slot
         +-- ID below initial next ID ---------------> keep charged, refuse
         +-- new ID, execution and size match -------> replay same ID
         +-- other shape ----------------------------> mismatch
```

A recovered execution row has no record of which request path wrote
it. An ordinary allocation and a drain can have identical stored
fields. Refuse even a genuine recovered drain in this model. Another
PID generation can still use its own key. Check exact release before
reuse, refusal and replay under debt, unchanged next ID, record count,
balances and queue front on a refusal, and zero allocation requests
during decisions. No persistent format or host behavior changes.

The [client limit test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance_tests/key_limit.rs)
moves the real counter near exhaustion in a separate process. Its
last two ordinary keys are `MAX - 2` and `MAX - 1`. The normal client
then refuses **all** new requests, including drains, even with bytes
and records free. Release by ID still works. A test request with an
explicit drain key confirms that the host still has capacity. The
[owner sequence](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/host_tests.rs)
wraps past the sentinel and skips occupied keys instead.

Before adoption, require a way to reconcile an ambiguous grant whose
reply and ID were lost without relying on the paused holder to exit.
Require an explicit decision on client key exhaustion. Enlarging a
memory budget cannot solve either problem. Run `admission::routing`,
`key_limit` and `wrapping_an_owner_key` in the Linux Reader tests.

### Settling a drain without the grant reply

**2026-12-31 · C2r, Linux model.** A recovered row alone is still
ambiguous. The [interruption tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/recovery_cost/bounded/lookup/admission/routing/separation/interrupted.rs)
ask what extra information would let a living holder abandon a
request after a restart.

```text
  1  One client per generation -> reserve only a vacant key
  2  Exclusive writer commits -> record actual publication sequence
  3  Client has one pending request
       +-- ID delivered -> clear pending before use
       +-- reply lost   -> block new submissions
  4  After restart, match pending to the normalized record
       +-- mismatch or missing proof -> no release
       +-- exact match -> release by holder and ID, never spend it
```

Require one continuous validated ledger and an independent trusted
notice before the grant reply. Keep the prior epoch, publication
sequence, key, class and size with the client generation. A predicted
next sequence cannot prove publication. Require the current epoch
to be newer and the record fully normalized. Reissuing the same
key and size must not let an old notice cancel its successor.

The last ordinary request can lose its reply too. In this model,
after settlement the counter stays exhausted for ordinary work.
A separate drain request can still use the reserved key. Releasing
a known ID consumes no new key. Run
`cargo test -p pgdatalake-core --lib admission::routing::separation`.

This models the additional notice by reading the committed sequence
under exclusive submission. The current wire supplies no such notice.
Missing proof, ledger replacement and coordination between concurrent
clients need a host decision. Keep ambiguous rows charged and the
proposed protocol off the serving path.

### Losing the release reply too

**2026-12-31 · C2s, Linux model.** The
[second interruption](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/recovery_cost/bounded/lookup/admission/routing/separation/interrupted.rs)
keeps one pending slot per surviving client on the same continuous
ledger. Issuing a release does not reopen the client. Keep its exact
generation and reservation ID until the current host confirms retirement.

```text
  Epoch 1  Published drain, grant reply lost       pending grant
  Epoch 2  Identify unspent grant, release cut    pending release
  Epoch 3  Still booked, retry commits, no reply  pending release
  Epoch 4  Confirm exact retirement               open for new work
  Epoch 5  New release pending, old reply arrives keep new receipt
```

On a retry, an already released ID is possible. Require a matching
receipt, a valid host at the requested epoch, an ID below the next
ID and no live reservation with that ID. Reject a stale epoch, another
generation or an earlier ID. A pending release blocks both ordinary
submissions and drains without consuming the last ordinary key.
Exhausting that counter does not block settlement in the model.

Run `cargo test -p pgdatalake-core --lib admission::routing::separation`.
This uses an injected pre-commit interruption and direct inspection of
the attached ledger. It still assumes the separate publication notice.
A replacement ledger or lost client state cannot supply that evidence.

### What survives a lost reply

**2026-12-31 · C2t, protocol audit.** Compare the
[Linux client and owner](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance.rs)
with the [record table](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/host.rs)
before applying the [lost reply model](#losing-the-release-reply-too).

| Evidence | Existing path | Consequence for linked recovery |
|---|---|---|
| Pending reserve | `try_reserve` saves the request before sending. `request_reservation` can register again and retry the same key, class, size and prefix flag. A successful grant returns an ID | A successful replay can recover credit. It cannot prove an exclusive fresh publication to an independent client |
| Record identity | `reserve_inner` replays the matching holder, generation, key, class and size. `reserve_drain_at_epoch` uses the holder generation and a reserved key, checking size | Replaying the same drain can identify a still live buffer. Never infer abandonment from that match |
| Known release | `resolve_locked` releases an unused recovered grant. `release_prefix` retains the unresolved suffix. The wire reports outcomes by position | Preserve ID and holder through retries. A terminal queue outcome alone does not supply the model's proof of retirement on a continuous ledger |
| Lost client state or replaced ledger | Registration reports budget state and epoch. A grant reply carries no independent publication sequence | Keep ambiguous credit charged. Require verified reconciliation or confirmed holder exit. Never cancel by key alone |

The model reads the committed sequence under exclusive submission
and checks the normalized record in the same ledger lineage. Neither
an epoch change nor a predicted next sequence establishes those facts.
Require an explicit protocol decision before relying on that model
for live refunds. Existing registration, release and drain behavior
stay unchanged.

### Evicting against both deficits

**2026-12-31 · C2q, Reader test only.** The
[bounded sweep](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/sweep.rs)
takes two remaining occupancy ceilings. The caller has already
deducted request size, reservations for execution and drain, and any
comparison allowance. These are inputs to a test, with no new knobs.

```text
  1  Both books within both ceilings? --> yes --> stop
  2  No initial candidates left? -----> yes --> decline
  3  Inspect oldest unvisited file
         scoped payload pinned -> preserve its position
         otherwise             -> unlink, check settled charges
  4  Repeat from 1, restore survivor order before returning
```

Visit at most the initial file count. Checking pins can inspect all
extents in a file. An outstanding scoped payload reference protects
the file. A second edge to the same body does not. Keep skipped files
in the recency queue, ahead of any unexamined suffix on return. Count
a pending refund until acknowledgement. A pass can remove every
eligible file and still fail. This is a bound on visits only.

With nine slots, seven are available for retention. Two four-byte
ranges on separate files consume six logical records. Another fill
temporarily needs four. Removing one file releases two metadata
records and 2,048 bytes in both modes. Only the separate copy also
returns a body record and four bytes. Both modes remove the same
victim. Neither can admit more work solely from a shared body saving.

Run `cargo test -p pgdatalake-core --lib experiment::sweep`. Cover
record pressure alone, either deficit remaining after one victim,
mixed and fully pinned queues and delayed refunds. The [combined sample](#both-indexes-during-reattachment)
checks one overlap with recovery.

### Both indexes during reattachment

**2026-12-31 · C2r, Linux test only.** The
[combined case](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/combined_recovery/aggregate.rs)
uses the [heap probe](#requested-heap-bytes) in one thread. Keep two
one-byte files in the real private index under synthetic reservations.
A separate hosted test owner has two scoped four-byte ranges and two
paused copies. Reattach a third, full ledger with unresolved holders,
finish both copies, then drop everything inside the window. Check zero
live bytes at the end.

```text
  Outside the recovering ledger, fund before use
    +-- input table and alignment allowance, counted once
    +-- 65,536 bytes for both pools, receipts and copies in this trace
    +-- 384 bytes per recovery slot for surviving state
    +-- 128 bytes per recovery slot for temporary work
```

Refuse scratch one byte short and admit at exact fit. These are
synthetic test allowances. The outer book, the pre-existing input
table and its preparation are outside the heap window. The window
includes both accounting tables of the test owner. Do not add inner
debits to those allocations again.

Peak requested heap bytes across 16 processes, x86-64 Linux, Rust
1.100.0, unoptimized. The same limits apply to both modes.

| Recovery slots | Separate copies | Linked body |
|---:|---:|---:|
| 8 | 21,008 | 20,956 |
| 64 | 39,576–40,488 | 39,524–39,980 |
| 1,024 | 426,904–430,096 | 426,300–430,140 |

Before attach, live requests were 15,064 and 15,012 bytes. The
payload difference was only four bytes. At eight slots the peak
came **after** attach. At 1,024 slots the ranges overlap. Recovery
index shape can outweigh that payload difference. Do not infer net
savings or an operator default. Real concurrency, allocator overhead,
shared mappings and process memory require separate measurement.

Run `cargo test -p pgdatalake-core --lib combined_recovery::aggregate -- --nocapture`.

### A copy during concurrent recovery

**2026-12-31 · C2s, Linux test only.** The
[pressure test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/combined_recovery/pressure.rs)
pauses a worker inside the first backend liveness check during
reattachment. The recovering table is independent. The active owner's
logical book funds the table, recovery and delivery together. The
physical book tracks cache charges only. Summing both double counts
the cache. Giving recovery an independent spending limit can admit a
second delivery one byte over the common budget.

```text
  S   recovery table slots, tested at 8, 64 and 1,024
  F   table bytes for S plus alignment allowance
  C   one payload reference and slice descriptor plus four output bytes
  P   F + 384*S + 128*S + 2*2,052 + 2*C

  worker    reserve recovery floor and scratch -> pause ------> resume
  reader    keep first copy live                 |               |
             try second at P-1 and P ------------+               |
             cancel, delay refund, retry after settlement        |
             resize index under a separate limit ----------------+
             decline until scratch refund settles -> retry
```

With one byte missing a three-byte copy fits and four bytes do not.
At exact fit cancel the full copy after assembly. Even a one-byte
copy must wait for settlement. In a separate step fund both the
old four-slot vector and its five-slot replacement. Refuse one
byte short without changing grants. Keep the old charge until
acknowledged. Check final release in all three books.

Repeat with separate and linked retention, holding peer load fixed
while changing its path. All twelve cases gave the same decisions.
Eight runs of the unoptimized Linux x86-64 test with Rust 1.100.0
showed a 3,616-byte peak and zero remaining requested bytes in the
delivery window. The matching linked case had **364 allocation
requests versus 376** in the other cases. These are internal test
observations. They do not prove equal timing or establish that a
requester can distinguish peers. Keep these counters private.

The [probe](#requested-heap-bytes) observes each thread separately.
The delivery window excludes vector growth. P is a logical admission
threshold for this trace. It excludes fixed owner controls, allocator
overhead and the rest of the process. Do not use it to size a host.
Run `cargo test -p pgdatalake-core --lib combined_recovery::pressure -- --nocapture`.

### Reconciling the two thread peaks

**2026-12-31 · C2t, Linux test build.** A 4,160-byte logical peak
for two files and two copies on x86-64 does not cover the Reader's
hosted tables, indexes and transient work. The
[concurrent test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/combined_recovery/pressure/envelope.rs)
funds the same synthetic 65,536-byte pool allowance as the
[single-thread control](#both-indexes-during-reattachment).
Refuse that allowance one byte short. Admit at exact fit before
starting recovery and Reader work.

```text
  S slots    F = fixed table including alignment
  budget     F + 384*S + 128*S + 65,536

  recovery   attach -> pause on first backend -> resume -> drop
                            |             |
  Reader                    create ..... drop
                            fill, pin, cancel, grow, deliver

  combined   F + max(recovery peak, paused live + Reader peak)
```

Hold recovery's live bytes and allocation count constant across
the entire Reader window. Require both threads to finish at zero.
Count F once. The pool allowance already covers the work those debits represent.
Adding them again or summing disjoint peaks would overstate demand.

In one Rust 1.100.0 x86-64 debug run, the largest combined samples
across the four combinations of path and linking limit were 20,177,
45,649 and 478,129 bytes for 8, 64 and 1,024 slots respectively.
The Reader peaked at 16,450 bytes or 16,398 with a matching link.
These observations vary with allocation layout and workload. They
include requested heap bytes in the two windows and the fixed charge.
Exclude the outer book, harness, table preparation, allocator overhead
and other process memory. Keep the samples private. No operator
default or process limit follows from them.

Run `cargo test -p pgdatalake-core --lib simultaneous_requests_fit_the_outer_envelope -- --nocapture`.

## Delivery gates

- **Observe first.** Compare the [offline examples](fixtures/range-payloads/README.md)
  with real ledger outcomes in future isolated tests. Exercise zero,
  one byte short, exact fit, slot exhaustion, missing holders, pinned
  replacement, simultaneous transfers and reload during a paused read.
  Expose fixed versus estimated bytes and refused reasons separately.
- **Remove one duplicate at a time.** In shared Anvai Lake I/O test
  local metadata references with either index off, stale proof, overwrite,
  failure between insertions, invalidation and every last-pin order.
  Compare direct reads, validation counts, payload lifetime and actual
  peak allocation with separate copies. Leave cross-grant links off.
- **Shadow targets before applying them.** Test demand error, skew,
  alias churn, idle backends, hard overrides equal to defaults, session
  rollback, repeated grow and shrink, peer refusal, OS pressure and restart.
  Check ledger replay, no oversubscription, bounded convergence after
  confirmed releases, no starvation or information leak and no extra
  mandatory failures under the approved workload. Require explicit
  resource, disclosure and latency thresholds before trials.
- **Adopt separately.** Test reusable logic without PostgreSQL. Keep
  authority, fairness, configuration, host accounting and execution in
  PostgreSQL. Check adapter parity for rows, errors, requests, cleanup
  and unchanged Arrow boundaries. Require reviewed scope, rollback and
  [host controls](21d-payload-tests.md) before any serving change.
  No adapter consumes the offline arithmetic.
