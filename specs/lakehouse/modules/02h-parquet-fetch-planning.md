# Choosing how much Parquet data to fetch

**Proposed design · 2026-12-21.** Anvai Lake I/O chooses the physical
read for one admitted object. It also decides whether retaining the
bytes is worthwhile. These are independent decisions. A full scan can
stream through a file once with no retention. A repeated point lookup
can retain only a footer, dictionary and a few pages.

No runtime default, provider capability or cache lifetime changes here.
Extend [02e's selector and preferences](02e-read-window-policy.md#shared-decision-and-ownership).
Keep the [delivery gates](02c-parquet-range-delivery.md) intact.

```text
  caller     current grant, intent, projection, limits, cancellation
                                     |
  Anvai Lake I/O                     v
   Iceberg visibility -----> admitted file, dependencies and row domains
   plain inventory -------->         |
                 verified coverage + decoder demand
                                     |
                  legal alternatives per file
                                     |
                  budget, cost and latency
                                     |
         origin ranges or stream -> validated bytes -> decoder
                                         |
                              optional funded retention
```

## What can change the decision

* Resolve visibility first. Iceberg keeps field mapping, schema evolution,
  snapshot, partition and delete semantics. Include equality keys and
  original positions for position deletes even when SQL omits them.
  Managed overlays remain in their existing owner. A [plain
  dataset](09c-parquet-resolution.md) uses authorized physical membership.
  Future log formats must resolve their own removes and deletion vectors.
  Never infer a grant from a path or use file reads as a fallback from
  failed table admission.
* One shared reader consumes the resulting physical evidence. Equal
  physical requirements, rights, budgets, cache state and observations
  must yield equal choices regardless of calling language or table format.
  A caller can require fewer speculative bytes. It cannot authorize more
  by declaring a bulk job. No query number, SQL spelling, table name,
  benchmark scale or deployment brand enters the decision.
* Extend the existing [ReadPreferences](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_policy.rs)
  and effective policy only where existing controls cannot express an
  intent. Keep library, caller profile, server, session and call override
  order. Respect explicit off, disabled group expansion, gap limits,
  interrupt eligibility and request caps. Resolve at open, share across
  workers and never multiply the scan budget by worker count. The host
  can describe its service prices and resource ceilings. All range
  generation, scoring and reuse decisions belong in Anvai Lake I/O.

## Generate candidates from missing bytes

1. Bind the exact object, length evidence and applicable validation rule.
   If no rows or fields require data, preserve the existing proven empty
   or metadata-only path. A whole-object digest alone cannot authenticate
   selected bytes. The present [published standalone reader](02f-file-reader-dispatch.md)
   verifies the whole object. A range-capable successor needs an approved
   immutable version or independently authenticated spans that meet the
   binding's exact integrity contract. Otherwise use a verified complete
   object within its budget or refuse. Never decode an unverified prefix.
2. For eligible range reads, retain the baseline first pull. Read only
   missing footer and index evidence whose expected savings justify it.
   Obtain a size from a trusted pin where available. A cold whole-file
   action can avoid a separate footer request only when already legal
   and funded. A footer already fetched is a sunk cost.
3. After conservative file and group pruning, compute required physical
   leaves, including nested repetition and definition data, predicate
   inputs, residuals, dictionary pages and any decoder dependencies.
   Use page windows only with sound row mapping, supported indexes,
   decoder demand and exact residual checks. Align columns by original
   rows, never by page ordinal. Without that evidence keep the necessary
   column chunks. Treat unsupported external offsets as errors.
4. Reject out-of-scope demand. Subtract validated resident
   intervals and account for shared in-flight work once. A pending fill
   is a wait option, never a hit. Budget its failure or cancellation.
   Enumerate exact demand, bounded unions of nearby spans, a dense
   group span, and eligible file coverage. Use actual physical offsets
   and compressed sizes. Include intervening bytes, metadata, gaps,
   repeated transfer of cached islands and split requests in each quote.
   A logical row group need not be one legal contiguous request.
5. A file can use different choices for different groups. Limit search
   by the current admitted horizon, candidate count, planning memory
   and deadline. Keep an ordinary demand plan available. Preserve first
   pull and continuation semantics for budgeted and auto scans. Neither
   speculative lookahead nor another participant establishes continuation.
   Explicit bulk intent may admit earlier expansion within its contract.
   Stop speculative work on early exit, backpressure or cancellation.

## Compare work on the critical path

Drop any plan that violates authority, integrity, version, byte, memory,
spill, concurrency or deadline limits. Retain the [02e objective](02e-read-window-policy.md#objective-and-thought-experiments)
over the remaining frontier and [08b accounting](08b-io-cost.md). Compare
the same demand and time horizon. Include validation and retry attempts,
metadata, billed requests, retrieval, transfer, compute and cache I/O.
Report request savings separately from elapsed time. A single origin GET
can feed many internal blocks. A set of disjoint ranges can require several
GETs. [S3 GetObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)

For an initial estimate let B be delivered aggregate bytes per second
for this path and L the unhidden startup time per request wave. A union
that removes W sequential waves but reads G extra bytes can save time
when W × L exceeds G / B plus incremental queue, validation and copy
time. Two fully overlapping GETs can save a request charge and zero
waves. Include lost parallel throughput when replacing them with a single
stream. This estimate guides candidate generation. It does not predict a
latency percentile or replace the cost objective.

Use bounded observations scoped to the transport, storage class, access
route and concurrency regime. Measure queue delay separately from origin
latency. Exclude hits from bandwidth estimates. Record attempted, useful,
discarded and retained bytes separately. Reset or age estimates after a
route or load change. Fall back to ordinary feasible demand with weak
evidence, unstable estimates or a tie. Never use one workload's measured
crossover as a universal percentage.

## Reuse without another cache

Reuse the existing [range owner](21a-instance-ranges.md) and
[validation contract](../23-reader-reuse.md). A complete file is a coverage
state under one verified identity. It does not require another key space,
service or full-size memory entry. Keep each transfer and publication
within its own limit. Bound decoder, hashing, staging, resident, writeback
and waiting work independently across all scans. A file larger than the
memory tier can only be retained through a qualified bounded disk path.
An unfunded optional fill must leave the ordinary feasible read available.

* A first broad stream may serve current demand without displacing the
  hot set. Estimate the incremental value of retaining the missing spans
  from demonstrated reuse or explicit repeat demand over a bounded horizon.
  Subtract revalidation, copy, disk write, eviction and competing tenant
  costs. Do not charge already required origin bytes twice. Compare against
  keeping only hot spans. Require a margin before changing course.
* Use one producer per compatible fill under the existing authority and
  version scope. Recheck grants even on hits. Do not extend validation
  age from usage. Bound waiters, transfer leadership only by the existing
  recovery rule and fence late replies. A cancelled consumer cannot
  invalidate another authorized consumer's completed data.
* For digest-only streaming into temporary storage, keep all blocks
  private until complete length and digest verification. Publish a
  coverage record only after its backing data is durable enough for the
  tier. An interruption, version change, missing block, corruption or
  eviction invalidates the corresponding coverage claim. Never mix old
  and new versions or silently relax integrity under pressure.

## Writer and rollout

[05d emission](05d-parquet-emission.md) owns encoding. Preserve field IDs,
compressed offsets, dictionary boundaries and usable statistics. Qualify
optional page and offset indexes against an independent decoder. Compare
clustering, chunk order, row-group targets, compression and file sizes on
a representative workload mix including ingestion, rewrite, maintenance
and retained-snapshot costs. Larger files do not ensure fewer groups.
Never rewrite a layout from an individual read decision.

1. **Observe first.** Record the baseline and legal alternatives with
   rejection reasons and bounded counters, without issuing trial GETs or
   changing cache admission. Replay against an independent interval oracle.
2. **Prove delivery.** Test sparse point and early LIMIT, contiguous and
   scattered projections, tiny and oversized files, selective and full
   groups, missing indexes, nested leaves, cold and warm paths, expiry,
   denial, slow storage, cancellation and constrained concurrent readers.
   A wider unused column between two useful columns must affect quotes.
   Identical coverage with different physical separation can change the
   winner. Increasing concurrency can eliminate the last saved wave.
3. **Prove reuse separately.** Force competing hot point reads and a
   one-off scan, repeated scans, cross-process fills, crash before
   publication, validator replacement, disk exhaustion and eviction.
   Test partial and complete hits. Compare results to source-visible
   Arrow rows, including adversarial deletes and duplicated keys.
4. **Qualify each caller.** Replay equal physical inputs through direct
   Rust, embedded Python, PostgreSQL FDW and managed scans, and the
   ProximaDB adapter as each becomes available. Use pinned, matched
   layouts to isolate protocol cost. Compare separate cold, warm and
   mixed-tenant passes. Retain failures and report aggregate time, first
   batch, tail latency, peak resources and cost. Hold out different data
   distributions and network profiles before promoting any default.

## Control precedence and the first implementation (2026-12-21)

One decision per layer. Hosts pass preferences and evidence. Anvai Lake I/O
resolves the settings and retains the final refusal at delivery. A metric
label describes the work after selection. It never sets concurrency.

```text
  predicates + deletes + projection  -> required physical inputs
                  |                      unknown evidence keeps data
  interrupt path + memory admission  -> permitted reader paths
                  |
  continuation + effective growth    -> permitted lookahead
                  |
  validated spans + group policy     -> exact / merged / whole quotes
                  |
  decoder demand + overlap class     -> bounded requests -> validation
                  |
  independent retention admission    -> optional reuse
```

For a continued group the portable planner compares exact demand, the
configured gap union and the whole span in compressed bytes. It reports
logical counts and sizes before cache lookup or retries. Keep the existing
selection order. A single union wins over redundant expansion. Otherwise
the whole group needs strict coverage and both byte caps. No improvement
in range count leaves the ordinary reader in charge. Preserve the first
group and require actual decoder agreement before delivery.

Continued group windows, touching runs and growing windows share the
resolved per-file prefetch width. An explicitly admitted small first batch
keeps its separate overlap bound. A blocked first request may hold a
slot and must never let an entire group bypass the width. Test four
projected leaves in two groups, with two adjacent leaves and two gaps
larger than the allowance. At width two, hold both responses of the first wave to avoid relying
on arrival order. Verify the second overlaps, the third waits and all
rows survive. The portable quote grants no authority and does no I/O.
