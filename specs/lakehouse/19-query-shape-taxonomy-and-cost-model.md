# Query-shape taxonomy, telemetry, and the cost-model ladder

The 2026-12-27 restart covers scan facts and PostgreSQL shadow
comparisons. Keep join legality and final costs in each optimizer.
See [scan evidence](modules/06o-portable-advice.md).

*(2026-12-22: no new work starts on the telemetry-backed plan selector of this document until the owner names it, and the R2 release train passing its gate is the occasion to ask. Pull requests open on that date land under their own gates. [Frozen tracks](12-roadmap.md#frozen-tracks))*

**2026-12-26.** The owner resumed only the
[shadow aggregation decision](#shadow-aggregation-decision) with 06f.
The serving selector remains frozen.

**Design decision draft.** Per-query tuning does not scale to the full benchmark surface. Qualification work on TPC-H and TPC-DS produced distinct pathology classes with different remedies, and the q1 fix proved one class closes with a single equivalence-proven rewrite. This spec fixes the taxonomy, the telemetry contract that makes classes self-identifying, and a staged cost model that ends with compiled (ONNX) decision models in the planner hot path.

**North star.** Every slow query classifies into one shape family whose remedy is a deterministic, equivalence-proven rewrite or transport change. A telemetry-backed cost layer chooses among proven-equivalent variants per query. Model decisions are microseconds, inspectable, and fail safe: a wrong model choice costs performance, never correctness.

## 1. Where this stands

The deterministic aggregate pullup covers the qualified q1, q6, and q35
shapes. The q35 path uses the same extension planner code on the fork and
stock PG19 as of #141. The matcher validates an eligible rewrite before the
application step. The pinned q35 comparison collects paired evidence for
entry 1. L1 and L2 selection have separate evidence gates.
[q35 planner receipt](#joined-input-extension-to-entry-1) ·
[Current progress](PROGRESS.md#reader-and-planner-performance)

The SF1 hotspot review distinguishes three decisions on measured plans.
A correlated aggregate can require a logical rewrite, a lowered semi join
can require better rescan costing, and a complete join-key interval can
have very different value across physical layouts. Use the recorded plan
and scan evidence when proposing a new shape family or cost feature.
[Ranked plans and controlled alternatives](modules/08c-tpcds-hotspots.md) ·
[SF1/SF10 tiled join costing and EXPLAIN contract](modules/08e-iceberg-join-tiles.md)

### Count-existence planning and telemetry

The PostgreSQL adapter recognizes a top-level conjunct of the form
`(SELECT count(*) FROM reader WHERE correlated_predicate) > 0` at planning
time. It requires the built-in aggregate and comparison against integer zero.
It preserves the complete Boolean predicate and the reader's permissions,
and delegates the relational EXISTS to the PostgreSQL planner. A separate,
uncorrelated one-row InitPlan retains the aggregate and comparison privilege
checks when a cached plan executes. The rule supports a direct Lakehouse FDW
or managed TableAM source on each side. The proof checks outer restrictions
and declines custom column types, including domains. Grouping, FILTER, limits, unsafe expressions and
row security keep the original count. The existing `lakehouse.agg_pullup`
switch controls this rule. It is on by default in the fork and, since
2026-12-17, in the stock PG19 package.

The fork records physical semi joins, anti joins and regular SubPlan references
under `reader_event.shape`. Each detailed scan carries PostgreSQL's
`estimated_rows_per_scan`, observed `rescan_calls`, and the kernel's
`file_open_queue` counters. A rescan callback counts a rewind request.
It can precede the first tuple and can reopen zero or many files. Compare it
with actual opens, wire bytes and requests before pricing repeated reads.
Existing typed training columns and older events remain readable. Missing
optional fields mean the producer did not report them. [Measured planner decisions](modules/08c-tpcds-hotspots.md)

The fork's admin-controlled `lakehouse.telemetry` defaults to off. Setting it
off suppresses new query events. It also suppresses the buffered event batch
if off at commit. A captured cursor fetched while disabled loses that sample.
Each suspended cursor owns its own measurement. Executor-active time excludes
idle time between fetches. The capture switch operates independently of query
planning, Iceberg visibility, optimizer metadata and operator-sharing consent.
Stock PG19 exposes plan diagnostics through EXPLAIN and installs no query event
table. Embedded hosts opt into collecting a stream observation at their own
sink. [Embedded observation contract](modules/02d-embedded-published-reader.md#stream-observations)

## 2. The taxonomy

| # | Shape family | Known members | Bottleneck signature (telemetry) | Remedy lever |
|---|---|---|---|---|
| A | Correlated aggregate SubPlan over a foreign or managed input, or a CTE over one | q1, q6, and the joined-input q35 | SubPlan loops multiply scan work; join placement determines how many rows reach it | Deterministic pullup to a grouped input and INNER join for the qualified strict comparison |
| B | Correlated EXPR SubPlans the pullup declines (volatile, OR-embedded, multi-level correlation, HAVING) | Population under qualification | Repeated scans on declined shapes | Proposed: materialize a parameter-independent inner first, then keyed memoization for the rest (§2, "Family B"). Eligible shapes are nonvolatile. Volatile shapes keep their evaluation semantics. |
| C | Row-transport-bound | q2, q7; TPC-H q2/q7 canaries | remote scan fast, executor + client slow; high row count ÷ scan time | typed batch/chunk transport or deeper pushdown |
| D | Overfetch | q9 (128 s), q5 | files examined = total files regardless of quals; no range-GET reduction | snapshot-stats pruning (per-file min/max), predicate pushdown past M1 |
| E | Cardinality misestimate on foreign tables | latent everywhere | planner estimated rows vs actual rows divergence; bad join order in EXPLAIN | stats ingestion (composed per-file value_counts + sampling — Iceberg has no global NDV; see §4b), ANALYZE-grade |

Assignment rule: a query enters exactly one family by its dominant telemetry signature; composites (A+D) are recorded as primary+secondary and each remedy applies independently.

### Why object storage needs the rewrite

**2026-12-17 · Decision reaffirmed.** Family A is fixed by a
deterministic rewrite inside the PostgreSQL planner, and family B's
remedies below are proposed on the same basis. The rewrite supplies
a plan shape PostgreSQL cannot produce for a correlated aggregate
subquery. Each repeated evaluation over a lakehouse input re-decodes
Parquet even when every byte is cached, because no tier holds decoded
rows the way shared buffers hold heap pages. It also refetches whatever
bytes are not retained. In the 2026-12-17 rerun on bound tables the
block cache served most repeats; with caching off at SF1 the repeats
refetched and fetching took roughly three quarters of the correlated
plan's time (see Evidence). Each claim below names its
source in the tree or its receipt.

#### What PostgreSQL does with a subquery

| Subquery | PostgreSQL treatment | Alternative plan available |
|---|---|---|
| Correlated `EXISTS` or `NOT EXISTS`, and `ANY` whose test expression references the outer query, in a top-level `WHERE` conjunct | Converted to a semi or anti join (`convert_EXISTS_sublink_to_join`, `convert_ANY_sublink_to_join`) | Yes, by ordinary join planning |
| Uncorrelated `EXISTS` or scalar (`EXPR`) | One InitPlan, run once | Not needed |
| Other uncorrelated `ANY`, including `NOT IN` without not-null proofs | Hashed SubPlan when it fits in hash memory (`work_mem` × `hash_mem_multiplier`), otherwise a SubPlan over a Material node | Not needed |
| **Correlated scalar aggregate (`EXPR`)** | **A SubPlan run once per outer row** | **None** |
| Any other correlated sublink, e.g. `ANY` whose test expression has no outer reference, `NOT IN`, or `EXISTS` under `OR` | A SubPlan run once per outer row, or a hashed alternative SubPlan for `EXISTS` under `OR` | Not by the planner |

`cost_subplan` charges a correlated `EXPR` SubPlan its full run cost per
call. That price affects where PostgreSQL places the qual and how it
orders joins. It cannot select a decorrelated plan, because the planner
generates none. Memoize caches parameterized nested-loop inner paths, not
SubPlans. Cost tuning alone therefore cannot remove the repetition. Only
a rewrite of the query tree can.

#### The cost of one repeat, by inner input

| Inner input | What a rescan does | Object requests per repeat | CPU per repeat |
|---|---|---|---|
| Heap table | Re-reads pages from shared buffers or the OS page cache | None | Tuple visits and the filter |
| Materialized CTE (q1) | Re-reads the CTE tuplestore, or its temp file after a spill | None | Tuple visits and the filter |
| Lakehouse FDW (q6, q35) | Rewinds the planned session without catalog or manifest work and reopens the inner's files (`lakehouse_ReScanForeignScan`) | None for a range the handle's caches still hold; one or more for each range they do not | Parquet decode, delete application and slot conversion again, because the caches hold encoded ranges |
| Managed TableAM | Rescans through `table_rescan`; published base files go through the same reader | As for the FDW, for base files | As for the FDW, plus the staged overlay |
| Any input under a Gather | A rescan stops the workers and starts new ones | One conditional request per object for each new worker handle | As above, in each worker |

The reader receives no correlated parameter. The FDW qual translation has
no `PARAM_EXEC` case, so every call reads the files that the inner's other
quals admit, with the values the statement fixes when it starts, and
PostgreSQL then filters the correlation key.
A SubPlan call therefore never reads less than a full inner scan. This
rules out the one case where a SubPlan could beat a grouped scan: a few
outer rows over an inner that prunes by the key.

#### When a repeat reaches the network

A repeat over object storage costs no request only if every range it
demands is still retained under its handle. It still costs a full
decode. Each of the following breaks the first condition:

1. **First read per handle.** A handle's first read of each object in a
   statement is a fetch or a conditional GET, even when the instance cache
   holds the bytes ([21a](modules/21a-instance-ranges.md), [spec 23 §6](23-reader-reuse.md)).
   A uniquely named `metadata.json` and manifests checked within
   `lakehouse.metadata_validation_ttl_sec` are the exception; the manifest list and
   the data files are not, except data files checked within
   `lakehouse.parquet_validation_ttl_sec`, off by default
   ([spec 23 §6](23-reader-reuse.md#checks-of-data-files-that-count-for-a-while--2026-12-27)).
   A serial rescan reuses the scan's session and handle, so this floor of
   one round trip per object is paid once per handle per statement, not
   per pass. Unlike a buffer hit, it never reaches zero.
2. **Working set larger than the retention tiers.** Validated Parquet
   ranges under an explicit storage grant are retained by the instance
   cache, or, with it off, by the backend's private budget
   (`lakehouse.range_cache_memory_kb`, 64 MiB by default) and its private
   spill (`lakehouse.range_cache_disk_kb`). The instance cache evicts its
   memory tier (`lakehouse.instance_cache_memory_kb`, 512 MiB by default) by
   least recently used file to checksummed disk ranges, promoted back on
   a verified read ([21a](modules/21a-instance-ranges.md)). The disk tier
   is on by default unless the default directory is memory-backed (as
   under systemd `PrivateTmp`) or inside the data directory, and it needs
   nonzero `range_cache_disk_kb` and `range_cache_memory_kb`. Those two
   settings gate the whole shared tier, memory included. The backend's
   choice (`attach_client` in `instance_cache.c`) has three outcomes:
   - **Private path** (the backend's own budget and spill): only with
     `lakehouse.instance_cache` off, `range_cache_disk_kb = 0`, on a
     platform other than Linux, or in a process that is not a regular
     backend or parallel worker under the postmaster.
   - **Instance tier**: with the instance cache on, it also needs
     positive `lakehouse.cache_max_bytes_kb`, `lakehouse.skip_file_head`,
     `lakehouse.reuse_scope = statement`, nonzero `range_cache_memory_kb`
     and `instance_cache_memory_kb`, an eligible leader and a live owner.
   - **No retention**: with the instance cache on, any failed condition in
     the previous item leaves the backend with no owner. It then retains
     no validated range, not even under its own handle, so every repeat
     refetches.
   A scan without a static storage grant (an origin-bound read) binds no
   validated-range lease at all and uses only the per-backend block cache
   described below. Zero `range_cache_memory_kb` bypasses validated
   ranges on both paths and purges the private tiers. With positive
   private memory, zero `range_cache_disk_kb` keeps only that memory
   available for validated ranges. A pass
   refetches from the network only once the working set exceeds memory
   and disk together; between the two, a repeat pays disk reads and
   verification. The per-backend block cache (`lakehouse.cache_max_bytes_kb`,
   256 MiB) holds metadata and the reads that carry no validator or use
   vended credentials, and evicts least recently used entries.
3. **Cache disabled** (`lakehouse.cache_max_bytes_kb = 0`). Both data tiers are
   bypassed and every pass refetches.
4. **Parallel rescans.** A Gather rescan starts new workers with new
   handles, so each pass pays condition 1 again in every worker.
5. **Concurrency.** Other scans share the instance budget and can evict
   the inner's ranges between passes.

#### Cost of the two shapes

For N candidate rows reaching a correlated SubPlan over an inner of F
files:

- **SubPlan:** N × (decode + filter of the admitted inner) + misses ×
  round-trip time + one request per object per handle. In the
  2026-12-11 measurement the misses were zero and the first term
  dominated; on 2026-12-17 (bound tables, block cache) they were few,
  and with caching off at SF1 every pass refetched.
- **Grouped rewrite:** one inner scan + one aggregation + one join, with
  the same per-handle floor.

The SubPlan grows linearly in N, and N depends on join placement and
row estimates. The rewrite does not depend on N. Retention can shrink the
SubPlan's network term to its floor, but never its decode term. Each
additional candidate row repeats a full inner scan, while the rewrite
instead pays one aggregation over the inner's rows. As long as the reader
receives no correlated parameter, the SubPlan can win only when N is
close to one. Cache settings cannot change that.

#### Evidence

- **2026-12-23 at `c646c5dba3d`: the SF10 cache-off pair passes under a
  memory cap; with nothing retained the gain is fetch work** (local
  runtime under [RULES §10](RULES.md#10-cloud-and-runtime-evidence), not
  a provider claim; release build on the wsl2-dev host; the 2026-12-11
  oracle pins and fixtures, schemas rebuilt, tables analyzed,
  `stats_source=recorded`). It answers the open-evidence question the
  failed 2026-12-17 arm left. The server ran in a user systemd scope
  with `MemoryMax=16G` and `MemorySwapMax=0` (the receipts carry this
  only in their configuration label), at the same
  `max_parallel_workers_per_gather` (2) as the other receipts. The host
  figures below are the operator's, from a sidecar record and not from
  the receipts: it sampled the load, the scope's memory, memory
  pressure and the host's TCP SYN retransmits every fifteen seconds
  ([host record](modules/fixtures/q35-pullup-20261223-host.json)). The
  host was quiet by agreement, with no other build, test or review: the
  highest sampled one-minute load was 2.25, and the host counted three
  TCP SYN retransmits in the forty minutes of the pair. Three samples
  per arm, each passing with the digest of the other arm.

  | Scale, setting | `agg_pullup` off | on | Range GETs off / on | Range bytes off / on |
  | --- | --- | --- | --- | --- |
  | SF10, defaults | 118.90 s (118.83–138.04) | 1.42 s (1.32–1.46) | 266 / 50–72 | 96.6 MB / 12.6–17.8 MB |
  | SF10, `cache_enabled` off | 358.50 s (358.48–360.44) | 1.52 s (1.51–1.68) | 28,461 / 72–88 | 11.56 GB / 13.1–20.0 MB |

  - *The defaults pair repeats 2026-12-17* (122.31 s against 1.54 s
    then; 266 against 64–78 range GETs). Every defaults sample again has
    block-cache misses equal to its origin GETs (`agg_pullup` off: 278
    misses = 266 range + 12 whole, against 28,205–28,213 hits).
  - *Without retention the gain is not a cache effect.* With
    `lakehouse.cache_enabled` off no tier retains bytes and the cache
    counters read zero, yet the rewrite is about 236× faster. Both arms
    keep the plan shapes of the defaults run: the correlated subplan
    still runs 123 times, and one execution sends 28,461 range GETs and
    11.56 GB, against 72–88 GETs and 13–20 MB once it is rewritten. The
    block cache thus saves the correlated plan about two thirds of its
    unretained time (358.50 s to 118.90 s; derived, not a measured phase
    split).
  - *Memory (sidecar record, not receipted per sample).* The scope's
    memory peaked at 0.21 GB over the pair, against the 16 GB cap, and
    memory pressure stayed at zero in every sidecar sample: the 11.56 GB
    is streamed, not held. So this arm, at this
    worker setting, does not need the memory that ran out on the host
    on 2026-12-17. What held about 120 GB then is still not shown.
  - *Cost.* No execution cost receipt is published for this pair
    ([RULES §10.1](RULES.md#101-benchmark-cost-reporting-2026-12-15)).
    The local rig has no cloud allocation, billed launch interval,
    measured storage residency or network tariff, and GET attempts are
    counted for the timed samples and the warmups only, not for setup
    or the analyzed-plan executions. Neither Spot nor On-Demand total cost nor
    cost per correct result is known.

  Receipts:
  [SF10 defaults](modules/fixtures/q35-pullup-20261223-defaults-sf10.json),
  [SF10 cache off](modules/fixtures/q35-pullup-20261223-nocache-sf10.json),
  and the [host record](modules/fixtures/q35-pullup-20261223-host.json).
- **2026-12-17 at `8d530762522`: the block cache absorbs most repeats;
  with caching off the SF1 passes refetch** (local runtime under
  [RULES §10](RULES.md#10-cloud-and-runtime-evidence), not a provider
  claim; release build on the wsl2-dev host; the 2026-12-11 oracle
  pins and fixtures, tables analyzed,
  `stats_source=recorded`). The tables are bound, so each read is
  origin-bound and the per-backend block cache is the only tier that
  retains bytes; the instance and private validated-range tiers take
  no part. Medians with min–max; range GETs and bytes per sample; no
  sample sent a HEAD. Three samples per arm except where noted.

  | Scale, setting | `agg_pullup` off | on | Range GETs off / on | Range bytes off / on |
  | --- | --- | --- | --- | --- |
  | SF1, defaults | 2.68 s (2.59–2.80) | 0.83 s (0.82–0.87) | 67 / 40–48 | 10.3 MB / 3.5–3.8 MB |
  | SF1, `cache_enabled` off | 10.03 s (10.01–10.03) | 0.94 s (0.91–0.95) | 816 / 52 | 152.4–152.6 MB / 4.0–4.3 MB |
  | SF10, defaults | 122.31 s (117.19–123.63) | 1.54 s (1.28–1.55) | 266 / 64–78 | 96.6 MB / 14.7–17.7 MB |
  | SF10, `cache_enabled` off (failed, unqualified) | 401.2 and 419.3 s, third sample failed | 1.60 and 1.77 s | 28,461 and 28,501 / 76–82 | 11.56–11.57 GB / 13.6–14.8 MB |

  - *Retention.* In every defaults sample the block cache's misses equal
    the origin GETs (SF10 off: 278 misses = 266 range + 12 whole GETs,
    against 28,205 hits). The analyzed plans still run the correlated
    subplan 17 times at SF1 and 123 times at SF10; the block cache
    serves most of those passes. With `lakehouse.cache_enabled` off at
    SF1 the correlated plan sends 816 range GETs (152 MB) against 67
    (10.3 MB) with the block cache; 816 is 17 × 48, a quotient, since
    the receipt does not split per-pass from outer-scan GETs.
  - *Requests now differ between the arms.* On 2026-12-11 the two
    arms' ledgers were equal in every class. Here the range GETs differ
    (SF10 266 against 64–78) while whole and stream GETs are equal. The
    retention mechanism is the same block cache in both runs; the
    plans differ (at SF10 the rewritten plan now runs under a Gather with
    three planned workers, each of its two `catalog_sales` scans
    returning about 5.0M rows, against a serial plan over two full
    14.4M-row scans then). The cause of the difference is not
    isolated.
  - *Time.* Under the defaults the rewrite is about 80× faster at SF10;
    on 2026-12-11 it was 16× on the same wsl2-dev host (19.7× on
    dataserver3). The rewritten arm's median fell from 35.73 s to
    1.54 s between the two runs, but the plan shape, the telemetry
    setting (on then, off now) and the refreshed statistics all
    differ, so no single change is credited. With caching off at SF1
    the correlated plan takes 10.03 s against 2.68 s with the block
    cache, so roughly three quarters of its time is fetching (derived,
    not a measured phase split; `read_profile` was off). The object
    store is reached over a LAN through user-space loopback forwarders.
  - *The failed arm.* The SF10 cache-off run's `agg_pullup`-off arm
    passed two samples, then its third ended with SQLSTATE 22000 after
    962.57 s and partial counters (11,846 range GETs). The receipt holds
    no error text or host state; the operator observed host memory
    exhaustion at that time (kernel log, not receipted). This arm
    qualifies no timing and supports no SF10 claim. It was rerun under a
    memory cap on 2026-12-23 and passed (above).

  Receipts:
  [SF1 defaults](modules/fixtures/q35-pullup-20261217-defaults-sf1.json),
  [SF10 defaults](modules/fixtures/q35-pullup-20261217-defaults-sf10.json),
  [SF1 cache off](modules/fixtures/q35-pullup-20261217-nocache-sf1.json),
  [SF10 cache off, failed](modules/fixtures/q35-pullup-20261217-nocache-sf10.json).
- **2026-12-11 defaults, before the instance cache: the cost is
  re-execution** (`bb950b63672`, five samples per arm on two hosts at SF1
  and SF10, exact snapshots).
  Both arms of every pair sent the same origin requests: 0 HEADs and
  248 range GETs at SF1, 2,016 at SF10. Without the rewrite the plan ran
  the correlated subplan 17 times at SF1 and 123 times at SF10, each time
  rescanning `catalog_sales` from bytes the statement's shared handle
  had retained in its block cache ([spec 23 §4](23-reader-reuse.md)). At
  the current head that cache no longer holds validated ranges; the
  instance and private tiers do. The 2026-12-17 rerun above repeats the
  pair on bound tables, which still read through the block cache, so
  the tiers remain unmeasured for q35. The median at SF10 was
  570.75 s off and 35.73 s on (wsl2-dev), and 1,418.71 s off and 72.12 s
  on (dataserver3)
  ([pair](#64-measurement-matrix-multi-hardware-multi-scale)). The
  rewrite removed repeated decode and processing, not requests.
- **Historical: before current reuse defaults** (2026-12-03, #141, one
  sample, forced date-first join order). The correlated plan sent 111
  HEADs and 1,944 range GETs (150.5 MB), and its inner ran 17 times with
  zero block-cache hits. The grouped rewrite sent 15 HEADs and 248 range
  GETs (17.8 MB). This predates the statement-scope reuse and
  `lakehouse.skip_file_head` defaults (2026-12-06) under which the 12-11
  ledgers were equal. It shows the network term when bytes are not
  retained ([attribution](21-cache-performance-plan.md#q35-plan-attribution),
  [joined-input receipt](#joined-input-extension-to-entry-1)).
- **Placement sets N.** In the cross-rig q35 comparison a later date
  restriction let more candidates reach the SubPlan. That arm reached its
  2,400 s timeout after 53,727 range GETs, against 1,944 for the
  date-first order.
- **Estimates set N** (q1, SF10). Under a `count(*)` wrapper the rewrite
  originally did not apply. An underestimated CTE turned the retained
  SubPlan into nested loops that did not finish in 200 s, while the
  rewritten q1 took 1.1 s. The inner was a CTE, so this case is CPU and
  placement, not object I/O.

#### Design rules that follow

1. Correlated aggregates are fixed in the query tree, by an
   equivalence-proven rewrite. Cost and cache settings alone are not a
   remedy for family A.
2. The matcher proves equivalence (NULLs, empty groups, duplicates and
   strict comparison) or declines and keeps the SubPlan. Volatile shapes
   always decline.
3. Family B needs an extension-owned remedy for the shapes the pullup
   declines, because PostgreSQL neither memoizes nor materializes a
   directly correlated SubPlan's inner: first a materialized
   parameter-independent inner, then keyed memoization (below).
4. L1 and L2 rank only variants the matcher validated. Their features
   must be available before planning (§6.3). Per-fingerprint history
   supplies past loop counts and requests per pass, with the zero-history
   sentinel for a first sighting. Inner bytes and retention fit (working
   set against the retention budget) are proposed additions to §6.3's
   list, derived from table statistics and the effective cache settings.
   A model never enables a rewrite.
5. If a future reader receives correlated parameters and prunes by key,
   the SubPlan can become cheaper for small N. The rewrite then becomes a
   costed choice for L1, and this section must be re-evaluated.
6. Steer where PostgreSQL has alternatives and rewrite where it has none.
   A plain nested loop over a remote inner has Hash, Merge and Materialize
   alternatives, so `lakehouse.nestloop_guard` removes the unmaterialized
   choice when a safer join is legal ([`fdw_join_guard.c`](../../src/backend/access/lakehouse/fdw_join_guard.c)).
   A correlated aggregate SubPlan has no alternative, so the rewrite
   supplies one. Both answer the same failure: an inner priced for one
   pass that runs once per outer row over object storage.
7. The rewrite is on by default in the fork and the stock package. The
   gap is PostgreSQL's, so it is the same on stock PG19.
   `lakehouse.agg_pullup = off` remains the operator escape hatch and the
   A/B arm. The aggregate pullup applies only to this extension's foreign
   tables and, in the fork, its managed TableAM tables (amended
   2026-12-17), on both sides, and declines a scan that may expand to
   inheritance children. A CTE body qualifies when it reads at least one
   of those tables and no other handler's foreign table,
   inheritance or partition parent, reference to another CTE (whose body
   the scope check does not see), or function in `FROM` (an inlined SQL
   function can read any table); local tables may join it. The outer
   query's other relations are not examined: the rewrite changes only the
   correlated subquery, and their scans keep their plans. The reason is the one
   behind the count-existence and pivot scopes: a loaded library plans
   every statement in the backend. The same switch also gates the
   count-existence rule, which in the fork also accepts managed TableAM
   tables. The scope is decided at plan time. A generic plan is
   invalidated by `ALTER FOREIGN DATA WRAPPER` and `ALTER SERVER`, but it
   survives a setting change or a change to the handler function's own
   catalog entry, such as a rename; run `DISCARD PLANS` or reconnect to
   apply a new policy to such cached queries.

#### Family B: materialize before memoizing

A declined shape whose inner scan does not depend on the outer row
(the correlation filter runs in PostgreSQL above the scan, as it does
while the reader receives no correlated parameter) can be fixed without
a keyed cache. Materialize the inner scan once, below the correlation
filter. Each repeat then reads a tuplestore, which by the cost table
costs no object requests, as for a materialized CTE. The tuplestore is
bounded by `work_mem` and spills to a temporary file, which adds a
`temp_file_limit` failure the original plan does not have.

PostgreSQL adds a Material node only above an uncorrelated or indirectly
correlated `ANY`/`ALL` SubPlan (`subselect.c`). It adds none to a directly
correlated SubPlan, and it never separates a scan's quals so that rows are
retained below the correlation filter. The extension must supply that step.

The SubPlan, its aggregate and its correlation filter stay unchanged, but
moving the scan's other quals below the filter changes which rows they
evaluate. The original plan evaluates them only on rows that pass the
correlation filter, or in the order PostgreSQL chose for the conjuncts.
Materializing evaluates them on every row of the inner. For example, with
inner rows `('A',1), ('B',2), ('Z',3)` and outer keys `A` and `B`, the
qual `1 / (x - 3) > 0` never sees the `Z` row in the original plan and
raises `division by zero` once materialized. The remedy therefore
declines unless every qual, target expression and set-returning function
it moves below the filter is proven error-free on all inputs, as the
pullup's guarded date arithmetic and the count-existence rule's safe
reader predicates already require. It also declines volatile expressions
(materializing runs them once instead of once per call) and a subquery
with row marks (`FOR UPDATE` or `FOR SHARE`).

Evaluate this remedy before keyed memoization in registry entry 2.
Memoization remains the remedy when the inner depends on the outer row,
when a moved expression cannot be proven error-free, or when the
retained rows exceed the budget.

#### Open evidence

| Question | Evidence that settles it |
|---|---|
| Why did the 2026-12-03 control see zero block-cache hits when the 2026-12-11 pair sent equal requests in both arms: the reuse defaults between them, the forced join order, or eviction? | Rerun the date-first control on current defaults. Record the inner's working-set bytes against each retention budget, hits per pass, `rescan_calls` and file-open counters. |
| How much of the gain is network once bytes are not retained, and is the 12-11 result unchanged at the current head? | Partly answered on 2026-12-17 and 2026-12-23 (Evidence) for bound tables: the block cache serves most repeats, the arms' range GETs now differ, and with caching off every pass refetches (at SF1 roughly three quarters and at SF10 about two thirds of the correlated plan's time). The 12-11 medians did not hold at the current head: SF10 fell from 570.75 s to 118.90 s without the rewrite and from 35.73 s to 1.42 s with it, while plan shape, telemetry setting and statistics also changed, so no single change is credited. Open: the instance and private validated-range tiers, which need the pair on unbound tables with a static storage grant and recorded delivery counters, and a working set above memory plus disk. |
| Does the SF10 cache-off arm qualify a timing? | Answered on 2026-12-23 (Evidence): yes. Both SF10 arms passed three samples with the server in a user scope with `MemoryMax=16G`, at the same parallel-worker setting as the other receipts. Memory pressure and the scope's memory were sampled every fifteen seconds into the published host record, not per sample; the scope peaked at 0.21 GB. Its first run (2026-12-17) failed during host memory exhaustion. |
| What do parallel rescans cost? | A Gather-under-SubPlan control that counts conditional requests per pass and per worker. |
| What does the rewrite cost on heap tables? | Paired heap and lakehouse runs of q1, q6 and q35 at one scale. The heap gain bounds the share of the gain that is independent of storage. |

## 3. Dependency order (foundational layers first)

```mermaid
flowchart TD
    T[Telemetry capture<br/>L0] --> F[Query fingerprint<br/>L0]
    F --> X[Taxonomy classifier<br/>deterministic rules]
    X --> R[Remedy registry<br/>pullup landed; entries added per slice]
    T --> C[Cost dataset<br/>fingerprint -> features -> outcome]
    C --> P[L1 parametric cost model<br/>regression fit, closed form]
    P --> M[L2 compiled variant selector<br/>ONNX in the hot path]
    R --> P
```

Hard ordering rules:

1. **Telemetry before taxonomy**: Keep the full-sweep classification provisional until its signatures are measured. Targeted q6 evidence supports correlated-aggregate pullup. The q4 profile shows repeated scans and large materialized inputs.
2. **Registry before model**: an ONNX model may only rank remedy registry entries whose equivalence is statically proven (pullup shape-proven; hashed subplan to be proven in its slice). A category with no proven remedy contributes no model features.
3. **Data before fit**: L1 fits only after the full labeled sweep (TPC-DS 99 + TPC-H 21) populates the dataset; L2 trains only if L1's residuals justify it (threshold: L1's wrong-variant rate ≥ 10% on the labeled sweep — the same quantity §7's L1 exit accepts below 10%).
4. **Compiled model last**: ONNX enters the hot path only after L1 proves the decision is (a) needed per-statement and (b) expressible as the small feature vector in §6.3.

## 4. Telemetry contract (L0)

### Reader event and training columns

The fork's 1.28 extension records one versioned `reader_event jsonb` per
captured execution in the private `lakehouse.query_stats` table. Capture
requires an explicit administrator opt-in. The ordinary
published FDW and managed TableAM scan both contribute backend I/O. The
scans of both faces supply plan-node file and row-group coverage. The managed
reader also reports footer decisions for published files opened by the TableAM
row cursor. The stock FDW exposes execution counters in EXPLAIN. Embedded
callers can read typed file and group counts from the shared Rust plan and batch stream.

| Training need | Representation and measurement scope |
|---|---|
| Group observations and sample over time | Existing typed `queryid`, `captured_at`, `dbid`, `userid`, `foreign_scans` and statement `total_ms`. Query identity describes a family and can change across server versions. Keep tenant and server version in the training dataset provenance. |
| Frequent shape and outcome projections | Six stored generated columns: `hash_joins integer`, `executor_active_ms double precision`, and bigint `origin_gets`, `origin_bytes`, `row_groups_examined`, `row_groups_pruned`. PostgreSQL computes them on insert from the event so row and payload agree. Training can scan these values without detoasting or parsing the JSON document. |
| Variable geometry and policy | The v1 event groups `executor`, `origin`, `shape`, `coverage` and a `scans` array. Each scan carries its plan-node ID, projected field counts by fixed/variable width and nullability, estimated plan width, window policy, opened file sizes from manifests, task counts, groups, and requested/peak granted open concurrency and grant waits. A nullable join-bound record describes build completion, observed keys and whether completion preceded first probe demand. |
| Retain history on Iceberg | The tenant archive takes the same six ordinary scalar columns plus `reader_event text` (UTF-8 JSON). Long training scans can project those physical Parquet columns. Upgrade both the managed table and its enrolled Iceberg schema. Existing archives can drain historical scalar-only rows. New events stay in the local retention window until the complete archive schema is available. The operator share function refuses the private raw-event archive. |

**Parallel join bounds (2026-12-13).** For an eligible parallel
probe of either face, `files.join_skipped` and `join_bound.observed_nonnull_keys` include
all participants. The leader accounts for each DSM epoch once, including
when it did not pull any rows. Count skipped file claims and non-NULL key
observations in the installed slots across passes. A build row contributing
to two slots can count twice. Active and complete flags describe the most
recent pass. A retry can reopen a previously skipped file, so derive actual
savings from the matching request controls. Other scan counters retain their
existing scope. `files.top_n_skipped` counts the files left out by a
[top N cutoff](modules/06r-scan-predicates.md#files-beyond-a-top-n-cutoff), of all
participants. Where it is not zero, the scan's actual rows are not the table's. See [module 02d](modules/02d-embedded-published-reader.md#physical-tile-selection).

**Scans of either face (2026-12-22).** The `scans` array describes foreign
scans and managed scans, and `face` in each entry is `foreign` or `managed`.
A managed table read through the custom scan or through core's sequential scan
has an entry when its scan opened a session on published files. A serial
managed scan opens at its first read, so one that was never read (`LIMIT 0`, a
cursor closed before its first `FETCH`) has no entry, where a foreign scan has
one. A parallel-aware managed scan opens at executor start, so one that was
never read has an entry. The counts of an entry are the leader's, except the join fields described
above. The limit of 32 entries and `scans_truncated` cover both faces.
`coverage.fdw_scans`, `coverage.row_groups_examined`,
`coverage.row_groups_pruned` and the generated columns still describe foreign
scans only.

Three keys need care when the faces are compared:

- `rescan_calls` counts the executor's calls on a foreign scan and on a managed
  custom scan. A managed table read through core's sequential scan misses a
  call that comes before its first read, because core opens that scan only then.
- `policy` holds the settings a scan ran under. A foreign scan takes them at
  executor start. A managed scan takes them when it opens, except
  `join_key_pruning`, `top_n_pruning`, `membership_reduction` and, on a table without a capture binding,
  `rowgroup_pruning`: the custom scan takes those at executor start, where
  the join filter, the cutoff and the reduction are attached. With `lakehouse.rowgroup_pruning = off`, both
  the foreign scan and the ordinary managed custom scan withhold the static
  predicate from the reader. PostgreSQL still evaluates the quals. Each
  execution of a prepared plan reads the switch again. For a cursor, the
  setting at `DECLARE` holds through `FETCH`. A bound scan checks the switch
  when it opens its cut, including protected reads.
- `file_open` in a parallel plan: a foreign participant opens one file at a
  time outside this accounting, so its `peak_grant` is 0. A managed participant
  records its grants.

**Managed row-group coverage.** The optional `coverage.managed_published`
object records `file_opens`, `row_groups_examined` and `row_groups_pruned`.
One `tableam_getnextslot` claim of a published file handle counts once. Groups
examined is the number in the opened footer, and groups pruned is the number
excluded by the reader. A cursor that returns one row can account for that
file's entire footer. Reopening a file on rescan counts again. Speculative
opens never claimed by the cursor, staged rows, row-version lookups and
separate COUNT paths are outside this source.

The scope is the leader's active executor calls, including nested work.
Between FETCH calls a suspended cursor accumulates nothing. Overlapping nested
execution records can include the same work. Worker counts are excluded and
`parallel_workers_included` is false. On a captured managed relation, zero
means the cursor recorded no such work. A missing object gives no measurement.
The existing generated row-group columns continue to describe FDW plan nodes.
The managed fields live in JSONB and use the same telemetry switch and
retention as the rest of the event.
[Paired managed and FDW qualification](modules/08f-shadow-estimates.md#manifest-traversal-and-within-file-coverage)

**Interpretation.** `executor_active_ms` is elapsed wall time inside the
leader's ExecutorStart, Run and Finish calls, including nested work.
`origin_gets` sums whole, range and stream reads. HEAD has its own JSON
counter. Bytes are logical object body bytes. Compare these with a signed
trace to attribute retries, REST traffic or request charges. Group counts
cover opened FDW files and accumulate across aliases and rescans. A managed
cut may have data I/O and no measured FDW groups. Parallel plans retain
leader observations in JSON and leave the whole-query I/O and group columns
NULL. Historical records have NULL for all six new fields. Measured zero
means a supported measurement observed none. Up to 32 scan details are
stored per execution with a truncation flag, while totals cover every foreign
scan in the tree.
The v1 event omits SQL, key values, object locators and credentials.

Administrators can set `lakehouse.telemetry_storage_attempts` (default off)
alongside `lakehouse.telemetry`. The fork then adds a versioned
`reader_event.storage.scoped_s3` summary for each captured statement. It covers
scoped FDW and managed readers driven during tracked executor intervals in
that backend, including the optimized managed-cut COUNT. The JSON stores a
total `attempts`, an `intervals_complete`
flag, and HTTP outcome counts for whole GET, ranged GET, HEAD, ListObjectsV2
and other methods. Each request appears in one status class, `unknown`
when no final response was observed, or `in_flight` at snapshot time.
Parallel-worker traffic, planner I/O, REST catalog calls, unscoped
transports and lower-level client retries lie outside this measurement.
Timing and body bytes retain their existing typed columns and logical scope.
The nested record flows into the existing archive through `reader_event`.

Use the scoped attempt total as a feature with its scope and coverage. A
missing record means capture was unavailable or disabled. Zero means the
active meter observed zero attempts at this boundary. Failed statements
follow the existing query telemetry capture rules. Keep provider-classified
usage and versioned monetary estimates in the costing workflow until that
classification has independent billing evidence.

**Selection and evolution.** Use estimated width, projection, eligibility
and cost data available at decision time to rank legal tiles. Treat actual
requests, bytes, groups pruned, observed build size and latency as outcomes.
Separate training and validation by workload family, pin and time. Add optional
dimensions inside the versioned event first. Promote a field after its units,
scope, missing-value behavior and a repeated training projection are stable.
A stored feature adds ingest work and storage in every measured row. Promote
only when a representative projection saves enough repeated extraction work.
Use a later migration for changed semantics. An index needs a demonstrated
selective lookup. Full-table training scans use the stored columns directly.

```sql
SELECT queryid, hash_joins, executor_active_ms, origin_gets, origin_bytes,
       row_groups_examined, row_groups_pruned
FROM lakehouse.query_stats
WHERE captured_at >= current_date - 7 AND row_groups_examined IS NOT NULL;
```

The paired pin and training smoke contains signed wire counts and warm scans
of 20,000 repeated events. The training test compares byte, group and join
aggregates over identical rows and measures insert cost for both layouts.
The temporary-heap benchmark excludes WAL and index maintenance. Replay
with `python3 scripts/perf/reader_feature_scan.py --dsn CONNECTION` in a
tenant session with read and temporary-table privileges. The recorded receipt
used five pairs; the runner now records three ([RULES §10](RULES.md#10-cloud-and-runtime-evidence)).
[Receipt](modules/fixtures/reader-geometry-telemetry.json) ·
[Tile contract](modules/02d-embedded-published-reader.md#physical-tile-selection)

### Join and scan row-estimate diagnostics

On the fork, an administrator can enable `lakehouse.telemetry_plan_rows`
(default off) alongside `lakehouse.telemetry`. The existing capture switch and
retention rules still apply. A serial reader query then uses PostgreSQL's
row-only node instrumentation and adds `plan_rows` and
`plan_rows_truncated` to the versioned JSONB event. It records up to 64
distinct join, hash build, materialization, memoization and foreign-scan
nodes. Entries carry the statement-local node and immediate child IDs, join
type when applicable, planning cost units, estimated rows per loop, total
actual rows and actual loop counts. An unbounded planner cost is recorded as JSON null. Divide actual rows by actual loops for
the per-invocation comparison. A skipped node has zero loops. A partially
consumed cursor reports only the rows it delivered. A foreign scan's rescan
callbacks and files opened remain independent counters. Parallel query
events omit this optional detail until worker totals can be attributed.

Join the node IDs to the FDW entries in the same event to associate an
estimate error with row-group coverage, rescans and object I/O. Stock
PostgreSQL provides the corresponding per-node rows and loops in
`EXPLAIN (ANALYZE, FORMAT JSON)`. Keep these PostgreSQL-specific plan
observations in the adapter. The shared reader continues to supply physical
observations for PostgreSQL and embedded consumers.
[Hotspot costing experiment](modules/08c-tpcds-hotspots.md#fdw-costing-experiment)

### 4a-gate. Telemetry policy layers and the pre-existing-wheels rule (2026-11-27)

**Gate layers.** The [capture policy guide](../../scripts/perf/capture-policy.md)
covers verification, delegation, login defaults and rollback.
`lakehouse.telemetry`, `lakehouse.telemetry_max_rows` and
`lakehouse.scan_stats_sample_rate` are `PGC_SUSET`. Administrators can set
fleet defaults in `postgresql.conf` or with `ALTER SYSTEM`, scope policy
using `ALTER DATABASE` or `ALTER ROLE`, and override it per session.
Ordinary users cannot change it by default. Telemetry policy is an
admin decision, and the internal tables are REVOKE ALL FROM PUBLIC with
owner-context inserts regardless (nothing user-visible changes). The
consent-gated operator share (§4a) stays the only cross-account path.

Both collectors skip read-only transactions. At commit each requests a
conditional row-exclusive lock on its destination tables and verifies
extension membership and name under that lock. A conflicting relation
lock drops that batch. The collectors have separate internal transactions,
so a storage failure in one preserves the other. SQLSTATE 57014 propagates
to the caller. Capture is best effort and unsuitable as an audit ledger.

**Do not re-collect what core already collects.** Query identity
(queryid), execution timing, row counts and buffer I/O per statement are
ALREADY captured by `pg_stat_statements` (shared-memory, fingerprinted,
gated by its own preload) — `lakehouse.query_stats` therefore stores
`queryid` so lakehouse rows JOIN against pg_stat_statements instead of
duplicating it; never add a column pg_stat_statements already carries
unless the lakehouse-specific dimension (below) requires it.

**What is genuinely lakehouse-new here** (the reason this telemetry
exists): foreign-scan counts, Iceberg files examined/pruned, row-groups
pruned, per-scan block-cache hits/misses/fetched bytes, snapshot/pin
identity, and per-fingerprint storage-op signatures — none of which any
core collector sees.

**Future aggregation path (do not build twice)**: PostgreSQL 18+
exposes the Custom Cumulative Statistics API
(PGSTAT_KIND_EXPERIMENTAL ids; wiki registry) — in-memory shared-mem
aggregation for extension counters. If lakehouse counters ever need
hot-path shared-memory aggregation (vs today's commit-time flush into
INTERNAL tables + Iceberg archive), implement them as a custom pgstat
kind there rather than a new bespoke collector.

**Query event retention.** `lakehouse.telemetry` defaults off and controls
capture. The former description of a bounded heap overstated what the
per-backend counter enforces. `lakehouse.telemetry_max_rows` sets a pruning
target of 100,000 rows by default. Zero disables automatic pruning. When
one backend reaches the target in its own flush counter, it tries to keep
the newest target number of visible records, ordered by `captured_at`.
Rows can exceed the target between passes. Short-lived sessions can each
exit below the trigger and grow the table indefinitely. Set a separate
storage policy when a hard limit is required.

- **Fingerprint**: `shape_hash` = a canonical walk of the parse tree emitting
  node-class tags only (sublink type, join kind, aggregate oid, operator oids —
  literal/constant values and rtable oids excluded), hashed with a version
  salt so walk changes invalidate old fingerprints explicitly;
  `param_signature` = the sorted list of bound-param value classes
  (numeric/string/bool/null), never raw values. Same fingerprint = same plan
  shape family = comparable runs.
- **Planner side**: plan time, rewrite entries applied/declined (line-level,
  from the existing DEBUG1 decl sites), chosen variant, **planner estimated
  row count per foreign scan** (family E's signature needs it — the pass
  records the estimate before rewrite and the post-rewrite shape after).
- **Scan side**: per foreign scan — **elapsed**, files examined, scan tasks,
  metadata rows, rows returned, catalog/S3 request counts and bytes (new
  capture plumbing through the Rust core + FDW exec state; today's EXPLAIN
  carries only files examined/pruned, tasks, rows, projection — the by-kind
  GET/byte/latency/tier counters of §4b do not exist yet).
- **Executor side**: per SubPlan — evaluation count, per-eval elapsed, rescan
  tuple count (the A/B signature), hashed-subplan hit/miss once B exists.
- **Resource**: backend CPU (getrusage), palloc high-water, tuplestore bytes
  spilled.
- **Phase attribution**: executor total is split into scan time (sum of
  foreign-scan elapsed), subplan time (sum of subplan elapsed), and other
  (difference) — family assignment ranks families by **largest attributed
  time share**; a family is "dominant" only above 50% of attributed time,
  otherwise the query is composite (primary + secondary).
- **QPS framing**: driver computes QPS = 1/median per fingerprint across
  builds; the regression signal for every slice.

`lakehouse_perf.py` gains `--telemetry`: one JSON line per query run (fingerprint, timings, counters, resources) appended to a dataset file. No new infrastructure; receipts discipline unchanged.

The [shadow estimator and SQL history interface](modules/08f-shadow-estimates.md) connects current PostgreSQL ANALYZE statistics with separately captured plan-node and object-read observations. It defines scope matching, missing observations and the gate before historical evidence may influence native path selection.

### 4a. Persistence and consent (L0.5)

Telemetry persists in **extension-internal, tenant-owned** tables — same posture as the staged-delta store (created by the extension script, `REVOKE ALL FROM PUBLIC`, no catalog visibility without explicit grant):

- **Latest records stay in heap**: `lakehouse.query_stats` is an internal
  TABLE (not a view — RULES §4 reserves `pg_lakehouse` for views; the
  capture-side naming is extension-internal), fields captured_at, dbid,
  userid, queryid, rows, total_ms, foreign_scans. The periodic pruning
  policy above applies. Capture runs as the
  table owner (RI-trigger user-context switch) so unprivileged invokers are
  captured without grants. The v1 reader event stores bounded per-scan detail. Additional proposed child streams land with the physical collector
  (§4c item 3): `lakehouse.query_stats_scans` (one row per foreign scan,
  FK by query row) and `lakehouse.query_stats_subplans` (one row per
  SubPlan) — per-scan and per-SubPlan counters never collapse into the
  parent row.
- **Flush = swallow-all**: the flush runs in the commit callback and must
  catch every failure (drop the batch, bump a dropped-batch counter, never
  ereport upward) — an unhandled error there cannot roll committed work
  back, but it tears down the session.
- **Aged records go to object store — TWO-PHASE, matching the publisher's
  real constraint** (it cannot emit segments staged in its own uncommitted
  transaction; verified in the capture slice): `flush_query_stats()` call N
  drains the heap into the tenant's managed Iceberg archive table
  (`USING lakehouse` + `attach_table`) and reports state 'staged' with a
  NULL snapshot; call N+1 (a later transaction) publishes via
  `publish_table` and reports state 'published' with the verified snapshot
  id. Tenant-specific by construction (their catalog, their warehouse).
- **Operator sharing is consent-gated, never implicit**: the consent ledger
  holds ONE row = one consent decision covering one endpoint
  (granted/endpoint/granted_by/granted_at/shared_at);
  `revoke_operator_telemetry()` closes it.
  `share_query_stats_with_operator()` fails closed (55000) until an admin
  calls `grant_operator_telemetry(endpoint)`.
  **Shareable projection (fixed now, not deferred)**: operator sharing
  releases per-fingerprint AGGREGATES only — fingerprint, call count,
  total/median time, scan counters — never raw rows, never userid, never
  `param_signature` (on a low-cardinality domain the param class IS the
  value), never column min/max values. Cross-tenant query-pattern
  correlation via shape fingerprints is inherent to fleet training and is
  part of what the consent covers; it is stated in the consent contract.
  Raw-row sharing requires a future consent-tier schema change, not this
  ledger. `table_stats`/`column_stats` (§4b) carry the same internal
  REVOKE-ALL posture and the same aggregate-only shareable rule.

### 4b. Physical and storage statistics catalogue (L0 collector)

Feeds families D (overfetch/pruning) and E (cardinality) and the cost model's currency. All collected from structures the core already parses (Iceberg manifests, Parquet footers) — **zero additional origin requests beyond the scan itself**.

**Current fork contract.** The [collector](../../src/backend/access/lakehouse/scan_stats.c)
records a sample of foreign scan executors at teardown. A single record
covers the files planned *after* pruning. Early termination, deletes and
rescans can all make the number of rows emitted differ from the sum of
file record counts. The table row includes source identity, snapshot,
counts of files, pruned files and tasks, planned rows and bytes, and a
delete flag. Each schema field gets a row with the same capture timestamp
on installations with `column_stats` (1.24 onward). A timestamp is useful
for correlation but carries no uniqueness guarantee. Only when every
planned file reports the field's value count (`metrics_covered` true)
does `value_count_upper` bound distinct values in that subset. Treat
incomplete sums, including zero, as unknown. They cannot prove uniqueness
or global NDV.

- `lakehouse.scan_stats_sample_rate` is a superuser-controlled probability
  in [0, 1], default 0. Set 1 for full capture. Decide once per eligible scan
  before enumerating tasks or fields. Zero also suppresses a pending
  batch at pre-commit. Read-only transactions, parallel workers, parallel
  scans, metadata counts and plain EXPLAIN skip collection. A serial node
  in a parallel plan may still qualify. Query telemetry and dynamic
  planner statistics have independent controls. `lakehouse_scan_stats_guc_init`
  registers the setting. `lakehouse_scan_stats_record` checks it before
  buffering, and `scan_stats_xact_callback` checks it again at pre-commit.
  All three are in `src/backend/access/lakehouse/scan_stats.c`.
- Keep at most 1,000 scans and 1,000 field rows per top-level transaction.
  Limit the endpoint, combined namespace and table, and each field name to
  1,024 bytes each. Skip a scan in full if it exceeds a limit. This can
  bias a sample against wide schemas and later scans in long transactions.
  DEBUG1 reports the number skipped for capacity at pre-commit.
  Observations describe work already performed, so they survive rollback
  to a savepoint. Top-level abort and PREPARE discard the sample.
- At pre-commit, check the original relation identities, extension
  membership and common owner. Allow table-only capture only on extension
  1.23 at both collection and pre-commit. On later versions skip a scan
  if the column destination is missing when starting a batch. Recheck
  on the next eligible scan. Skip a batch on a conflicting relation
  lock. Bind typed arrays for one INSERT per destination under a restricted
  search path in one internal subtransaction. A failed INSERT discards both
  writes and warns. Cancellation propagates. Statistics still generate
  heap and index WAL when enabled.
- Run [prune_scan_stats.sql](../../scripts/perf/prune_scan_stats.sql)
  separately as the owner on 1.24 or later. Supply a positive UTC age in
  days and a batch size up to 10,000 per table. Locked rows are skipped.
  Expired table and field rows can age out in different batches. Each
  statement has a timeout because the existing indexes cover relation and
  snapshot, leaving age selection potentially expensive. No job runs by
  default. Monitor backlog, WAL and vacuum progress, and lower the sample
  rate or turn collection off if cleanup cannot keep pace. The transaction
  limit bounds memory and commit work, while disk use depends on retention.

**Target snapshot catalogue.** A future full-snapshot inventory needs
verified coverage across the entire pinned snapshot. Keep it separate
from executor samples. The target fields include the following.

| Field | Feeds |
|---|---|
| row_count, data-file count, delete-file count/bytes, file size min/avg/total | E cardinality; D pruning benefit |
| **manifest-list + per-manifest bytes/counts** | the lists-vs-gets tradeoff: planning GETs scale with manifest count — visible before any manifest-cache slice |
| partition fields + transforms vs regular columns | pruning tier 0 (manifest-level) |
| column count, avg row width (Parquet footer), total bytes | wide/narrow → projection pushdown + batch-transport value (family C) |

Per-column stats (`lakehouse.column_stats`): null count, min/max presence,
datatype class, and the derived **filterability tier**. Iceberg carries NO
global NDV — the tier derives from per-file `value_counts` composed by sum
(AN EXPLICIT OVERESTIMATE when values repeat across files; Parquet footer
`distinct_count` used where present and the composed value recorded as
upper-bound), with fixed thresholds and precedence:

- **T0 partition column** (manifest-level prune) — first match wins.
- **T4 unfilterable**: nested type, or no metrics (all bounds absent).
- **T3 boolean/temporal**: boolean columns; date/timestamp columns with
  min/max present (range prune with high selectivity per unit range).
- **T2 enum-like**: composed-NDV ≤ 100 AND composed-NDV/row_count ≤ 0.05
  (dictionary/value-set prune).
- **T1 high-selectivity**: composed-NDV > 100 and min/max present
  (row-group prune).
- else **T4**.

Precedence is strictly top-down; a boolean column is T3, never T2. Raw
min/max values stay tenant-local (§4a); only the tier and aggregates are
shareable. Family E's remedy uses the same composed cardinalities plus
sampling, never a nonexistent Iceberg NDV field.

**Composed manifest bounds (core export).** The reader composes every
schema field's manifest metrics over the pinned snapshot's planned data
files (`pgdatalake-core::stat_bounds`) and exports them with no data I/O, in
`pg_datalake_scan_column_stats_v2` (per field: type code and decimal
shape, record count, summed null and value counts, the number of files
reporting counts, null counts and both bounds, and the table-wide lower
and upper bounds). Contract:

- Bounds are composed only over files reporting both bounds, decoded per
  the Iceberg single-value encodings with promotion by byte length (a
  4-byte bound on a `long` field was an `int`, on `timestamp` a `date`,
  on `double` a `float`); a bound on a date-promoted timestamp is
  converted to the field's unit. Decimal bounds are big-endian two's
  complement up to 16 bytes. A 4-byte bound on a `timestamptz` field is
  accepted as the same date promotion although the spec's bounds
  inference disallows it there: tolerance of input a conforming writer
  cannot produce.
- String, uuid, fixed, binary and boolean bounds are never decoded:
  writers may truncate the first four, so an upper bound would not be an
  upper bound; a boolean's bounds say no more than its two values. A
  non-finite float bound (NaN or infinite) is refused; a wrong length is
  refused, never guessed.
- A file whose bounds are inverted contributes the range between them.
- A bound is exact only when `files_with_bounds == files` and a null
  fraction only when `files_with_null_counts == files`; partial values are
  estimates, never pruning facts. The existing `has_bounds` and
  `covered` keep their meaning (any bound reported; every file reported
  `value_counts`, which holds vacuously when there is no file).
- Some writers include nulls in `value_counts`: derive non-null values as
  `min(values, record_count - nulls)`, clamped at zero, and cap any
  distinct count at `record_count`.

The planner statistics provider reads this export under
`lakehouse.stats_source = dynamic`, the default
([module 06d](modules/06d-planner-statistics-sources.md)).

Storage-op telemetry per scan (extends the #66 canary counters, recorded into query_stats): ListObjects count, GetObject count **by kind** (manifest-list, manifest, footer, data-range, DV), bytes per kind, latency p50/p90, **object storage tier** (from storage-class headers), and avoided-bytes/GETs vs the unpruned baseline. A per-deployment pricing table (GUC) turns counters into a cost-per-query currency alongside time — a Glacier range-GET prices retrieval fees and latency differently from Standard, which the L1 model must respect.

### 4c. Slice interdependencies (binding order)

1. `feat/spec-19-cbo-taxonomy` (this spec) — the contract.
2. **Query-stats capture** (L0, branch `feat/telemetry-stats`): internal table + hooks + retention + flush/share/consent. Depends on: this spec. Blocks: everything below.
3. **Physical stats collector** (L0) records sampled scan observations in `table_stats` and `column_stats` under §4b. It depends on the persistence and consent machinery in 2. Only a source with verified coverage may supply whole-snapshot inputs to families D and E.
4. **Full-sweep qualification with telemetry** identifies the queries that retain a correlated SubPlan and records their dominant signatures. Label every TPC-DS 99 and TPC-H 21 query. Depends on 2, with 3 required for D/E labels. Supplies the evidence for 5.
5. **Registry entry 2 — hashed EXPR SubPlans** requires confirmed family-B shapes from 4, an equivalence table with NULL parity per operator, a matcher, and fixtures. Entry 2 supplies a variant for L1 selection on verified family-B shapes.
6. **L1 parametric model** requires the labeled dataset from 4. Entry 1 can be measured against the ordinary plan before entry 2 qualifies. Family B enters selection only after 5 passes. Blocks: 7.
7. **L2 ONNX selector** — depends on: 6's residuals justifying it (§3 rule 3).

Entry 1 already offers a validated rewrite and an ordinary-plan control for
q1, q6 and q35. Use the match's shape and remedy identity alongside CTE
statistics, foreign cardinality and labeled execution telemetry when
qualifying selection. Record physical reader policies with the training
outcomes. Range overlap changes the cost of delivering an admitted scan.
It supplies measurement context for the selector while the registry supplies
the proof of SQL equivalence. [Cross-module dependency
order](modules/README.md#reader-performance-and-planner-dependencies)

## 5. Remedy registry (L1)

Each entry: matcher (deterministic, fail-safe declines), rewrite (equivalence proof obligation), telemetry signature it targets, decline behavior (SubPlan kept). **Registry entry template obligations: an equivalence proof AND a volatile-decline clause** — any memoization- or rewrite-bearing remedy must decline shapes containing volatile functions (a cached or moved volatile evaluation changes observable behavior). Entry 1 is the landed pullup (volatile decline already enforced); entry 2 (hashed EXPR SubPlans — note the family-B population is *correlated* EXPR SubPlans; uncorrelated ones already run once via InitPlan) carries the next proof obligations: the NULL-parity table per operator AND volatile-declined memoization. Transport (C) and pruning (D) land as their own slices; E is a stats slice. **Entry 3 (CTE pivot, landed 2026-11-27, hardened & extended 2026-12-12)**: a CTE referenced ≥2× whose per-reference quals carry discriminator equalities (sale_type/dyear literals) self-joins on CTE-output columns with no pg_statistic — the rewrite folds each reference's discriminator quals into branch-specific conditional aggregates (`AGG(expr) FILTER (WHERE discriminator)` for keys live in that branch and `NULL` constants for branch-constant dead keys), pushes the disjunction of live non-constant discriminator conditions (e.g. `d_year = 1999 OR d_year = 1999 + 1`) into each leaf's top-level `WHERE` (B5-C), and merges mutually-exclusive `UNION ALL` branches into a single `GROUP BY G` row per group via `any_value()` (B5-A1, restricted to deterministic value-unique group-column types; the outer self-join stays intact and composes with `cte_stats_hook` group-key NDV). Matcher declines: DISTINCT/FILTER/ordered/star aggregates, `GROUPING SETS`, aggregates outside the reviewed NULL-on-empty built-ins (including both forms of `COUNT`), volatile functions, `LATERAL` RTEs, non-btree-equality or reversed discriminator quals, unguarded non-NULL `CASE ... ELSE` defaults, resjunk `GROUP BY` columns, SRFs, and non-group/non-discriminator/non-aggregate leaf outputs. Gate: `lakehouse.cte_pivot`. The registry is the only place ML may later influence: **the model ranks entries; it never bypasses the matcher.**

**Entry 3 implementation contract** (this fork's parse structures; all validated before any mutation — a decline leaves the parse untouched):
- **Shape**: CTE = flat `UNION ALL` tree of grouped aggregate leaves (or a single grouped leaf; no nested set-op RTEs, no extra clauses on the set-op parent such as `LIMIT`/`ORDER BY`/`DISTINCT`, no `GROUPING SETS`, no resjunk `GROUP BY` columns, no leaf/outer SRFs, no outer `GROUP BY`/`HAVING`/`DISTINCT`/`WINDOW`/`LATERAL`). Every non-junk leaf output is an eligible `Aggref`, a discriminator column (`Var` or `Const` matching the resolved CTE column type and collation), or a `GROUP BY` column. Every outer reference carries ≥1 discriminator qual `Var(ref) = rhs` (column on the left, strict grouping equality with identical deterministic collation and operand types or the exact built-in bigint = integer comparison, a non-NULL literal or the sum of two integer literals on the right), and every reference constrains every `Var` discriminator column removed from `GROUP BY`.
- **Equivalence obligations**: `AGG(expr) FILTER (WHERE p)` over the coarsened GROUP BY receives the original multiset of inputs for each requested subset, for normal non-DISTINCT / non-FILTER / non-ordered / non-star aggregates that provably return `NULL` on an empty subset (the built-in `SUM`, `AVG` and selected scalar `MIN` and `MAX` overloads listed in `cte_pivot_agg_null_on_empty`). User-defined transitions and `COUNT` decline. Once clones are built, replace each obsolete original aggregate with a typed NULL. Computing it unfiltered after coarsening can overflow across otherwise valid groups. Empty subsets yield NULL where the original had no row — safe only when no row with NULL clones for any reference can satisfy all remaining top-level conjuncts simultaneously. A 3-valued powerset truth evaluator (`cte_pivot_truth` over `{N, T, F}`) proves for every reference that at least one remaining conjunct reading its aggregate columns cannot evaluate to `TRUE` when that reference's aggregate columns are `NULL` and the other top-level conjuncts are `TRUE` (admitting `q4`/`q74` `ELSE NULL` and `q11` top-level-guarded `ELSE 0.0`, while declining `OR`, `COALESCE`, `ScalarArrayOpExpr`, multi-`WHEN` short-circuits, and unguarded non-`NULL` `CASE` results).
- Only consider default CTE materialization. Respect both explicit materialization directives. Require exactly one CTE. Every outer source must reference it at the current level so all inputs pass the same predicate checks. A sibling CTE can otherwise change how often a hidden cast runs after join reordering. Require direct column or literal projections, simple literal limits and offsets and no outer sublinks or aggregates. Decline domain casts with hidden checks and expressions inspecting physical storage. Decline explicit function calls, user-defined operators and functions with omitted arguments. Only immutable strict built-in implicit casts of literals may appear as function expressions, with one exception for checked integer sums inside the membership lists defined below. A default argument can hide a volatile computation.
- **Before any fold**, even for one leaf, apply the representation and comparison checks below to every grouping column. Require built-in B-tree and any applicable hash families and comparison functions. A user-defined default varchar operator class can combine case-distinct strings even under C collation. Use the same scalar type list for literal discriminators. Both operands of remaining comparisons must be those scalars or numeric, real or double precision. Even a built-in array comparison can invoke user-defined element equality and change its call count. Require identical leaf and resolved types, typmods and collations, a valid deterministic collation for collatable types and the same grouping equality. A timestamp promoted across a daylight-saving gap can otherwise combine distinct groups. Preserve branch-local aggregate type coercions separately.
- Check volatility over the full query including join conditions. Reject outer explicit joins whose alias Vars may hide redirected reads. Only relations, inner joins and grouping entries are eligible in the leaf range table. Decline relations with virtual generated columns because core expands their expressions later. A pushed year filter could otherwise evaluate a division on a row rejected by a join. Require the default ascending or descending scalar ordering on outer keys because custom sort operators can invoke an unseen comparator. Leaf WHERE and ON admit conjunctions of direct int4 or int8 equalities between columns or literals and integer membership as specified below. SQL/JSON constructors and polymorphic concatenation can dispatch to a volatile cast invisible to the expression walker. Require each discriminator to be a literal or an actual grouping column. A primary key on a parent does not establish that its inherited rows agree on the discriminator. Lateral sources and references to earlier CTEs decline before adding a query level.
- **Integer membership, 2026-12-13.** At parse time, allow positive built-in equality membership of a direct int4 or int8 column in a one-dimensional array of the same type. Accept non-null literals, checked addition of two int4 constants and the implicit built-in widening of either int4 form to int8. Reject overflow, nonconstant operands, explicit expression casts and user operators. Keep the original predicate unchanged. The proof is local to the array and does not authorize evaluating arbitrary expressions during planning. This extends the earlier int4 literal rule because the shipped query78 uses a bigint year and `1999+1` with fixed-scale numeric MAX. Check ordered bags against DuckDB and both PostgreSQL plans. Keep the floating-point extrema refusal.
- **Branch merge law (B5-A1)**: Check the current role's EXECUTE privilege for the added `any_value` aggregate. Preserve the unmerged fold when permission is absent. Track role and function dependencies on either decision so a prepared query replans after a role or grant change. For eligible queries, mutually-exclusive `UNION ALL` branches with identical remaining `GROUP BY G` positions are wrapped in one `GROUP BY G` query merging appended clone columns with `any_value()` only when every column in `G` has a deterministic, representation-unique type (`int2`/`int4`/`int8`, `bool`, `date`, `time`, `timestamp`, `timestamptz`, `text`/`varchar` with deterministic collation, `name`, `uuid`, `bytea`) with valid default `<`/`=` operators — never collapsing equal-but-distinguishable values (`numeric` scale, `float8` `-0`/`+0`, `timetz`, `bpchar`, non-deterministic collations or custom enum equivalence) or failing on non-sortable types (`xid`).
- **GROUP BY coarsening law.** Both stock PostgreSQL 19 and the fork represent grouped outputs as GROUP Vars over an `RTE_GROUP` whose `groupexprs` mirror the GROUP BY traversal. `flatten_group_exprs` skips the arguments and filters of an Aggref. Remove discriminator expressions only as a **trailing suffix** of `groupexprs` that leaves at least one grouping column. In q4, `d_year` is last. Truncate `groupClause` and `groupexprs` together. Build each FILTER from a fresh copy of the underlying base `Var` and use the constant values of its own branch. For example, `sale_type` differs by channel in q4.
- **Tied extrema.** A tied MIN or MAX must have one representation. Admit integer and supported date/time overloads, plus fixed-scale numeric columns. Unconstrained numeric scale affects the precision of later division. Floating signed zero and text collation ties also keep the ordinary plan.
- **Numeric reproducibility.** Keep the ordinary plan for SUM(money), SUM(interval) and AVG(interval). A different order can overflow an intermediate value even for a requested group whose final result fits. Unordered floating-point SUM and AVG can round differently when grouping changes the order of addition. Cancellation and intermediate overflow can even change a threshold decision or raise an error. Use exact decimal measures for reproducible comparisons. The DuckDB fixture uses binary-exact amounts for qualifying rows and tests an extreme ratio on an absent join pair. No general cross-engine floating-point equality is claimed.
- **Evaluation scope.** Measures are direct inputs or the additive numeric or double precision expressions used in the shipped price queries, with division limited to a literal two. A default CTE can skip unrequested groups. For example, an overflowing sum confined to a discarded third year can disappear. Use explicit `AS MATERIALIZED` to keep that evaluation fence. Compare rows for defined results and verify errors at explicit fences separately.
- **Missing groups.** A join filter can run after a scan predicate. Proving final NULL rejection alone cannot prevent an exception from a synthetic row. Limit each remaining conjunct to a strict B-tree comparison over simple values or the single-WHEN aggregate ratio with a constant fallback. Require the numerator and denominator to be aggregate columns from different aliases. Once the truth proof succeeds, add a scan filter per alias requiring at least one non-NULL clone. This excludes a missing year before it can form a join pair that evaluates an unrelated overflowing ratio. Keep the original plan for other expressions. This rule covers synthetic rows only. With three or more aliases a different join order can evaluate a ratio between two real groups before a third alias eliminates the pair. Ensure the CASE guards the actual divisor and that division is defined for every candidate pair, including pairs absent from the final answer. A change of join order can expose a division by zero or overflow there. The matcher supports the six-reference q4 and four-reference q11 shapes without requiring a separate presence column or a new subquery for every alias.
- **Output-width law.** Before widening, require `base columns + distinct keys × aggregate columns <= MaxTupleAttributeNumber`. Each intermediate UNION must agree with the final output types, typmods and collations. Otherwise an earlier rounding step could disappear. Append clone columns to every width descriptor, including branch leaf targetLists, every SetOperationStmt's colTypes/colTypmods/colCollations (visiting both sides without short-circuiting), the CTE query's own targetList (as Vars over the leftmost leaf — `flatten_simple_union_all` makes it the CTE's physical output), `ctecoltypes/coltypmods/colcollations`, and each reference/branch RTE's `coltypes` + `eref->colnames`.
- **Branch types may differ** (real schemas mix double precision and numeric money columns): each branch contributes its own native Aggref clone; column metadata comes from the UNION's resolved type in `ctecoltypes`, and each conversion must be identity, a binary relabel or a strict immutable built-in implicit cast. A custom implicit cast could turn NULL into a fabricated value after validation. Different aggregate positions decline. Clones are never shared across branches — a foreign branch's Aggref carries Vars over the wrong base relation.
- **Pre-mutation contract (binding)**: every decline is decided in a validation pass BEFORE the first mutation; mid-mutation declines are internal errors, never reachable. The sweep covers fromlist `JoinExpr` ON quals, remaining quals, `targetList`, and nested `SubLink` `Query` subtrees (via `query_tree_walker`, checking root nodes as well as children) — any whole-row reference, any discriminator read in remapped locations, any `agg`/`disc` read in join ON, or any column read at depth > 0 declines the whole rewrite.
- Declines keep the ordinary plan (fail-safe); DEBUG1 receipts name every decline reason so a silent decline cannot pass review or the fixture. Fixture: `src/test/lakehouse/fixtures/cte-pivot-check.py` (oracle A/B with the gate, DEBUG receipt assert, B5-A1/C pins, decline-preservation cases, mixed branch types, and soundness regression cases).
- The independent [DuckDB parity check](../../src/test/lakehouse/fixtures/cte-pivot-parity.py) runs the shipped q4, q11 and query78 text over three small deterministic datasets. Require identical ordered rows with duplicates for the ordinary and folded PostgreSQL plans with hash aggregation enabled and disabled. Require the merge receipt on both enabled runs. Use PostgreSQL alone for SQLSTATE, precision, collation and volatility checks.

### PostgreSQL hosts for entry 3

Both builds compile [the same matcher and transformation](../../src/backend/access/lakehouse/cte_pivot.c).
The [planner adapter](../../src/backend/access/lakehouse/planner_rewrites.c)
sets the package default, checks host scope over the collected CTE leaves,
calls the next planner once and records the role and aggregate dependencies
on the resulting plan. The fork keeps its default on, including eligible
heap queries. Its managed COUNT rewrite and CTE statistics collection stay
on the fork. Collect statistics before the pivot removes discriminator
predicates and end the statistics scope on success or error.

For entry 3, select the original query or the CTE query immediately below
a chain of bare built-in `count(*)` wrappers. Each wrapper must have one
ordinary FROM subquery and no other expression, qualification, grouping,
sort, limit, lock or CTE. Decline lateral and view inputs, security
barriers, row security, modifying CTEs and volatile child expressions.
Apply the existing matcher in the selected query's own range table. Keep
every wrapper and the child's original result boundaries. The pivot
preserves the child multiset, so applying the same count to that result
preserves cardinality, including zero. A second count still sees one row.

Each aggregate wrapper preserves a planner level and has no sibling
input. Match fork discriminator hints by defining level, CTE name,
column name and ordinal. Deduplicate typed literal representations within
each such output using PostgreSQL node equality. This preserves high bits
and compares pass-by-reference values by content. It estimates distinct
literals without invoking SQL equality operators. Resolve the defining level by subtracting
`ctelevelsup` from the consumer's planner level. A nested CTE can reuse
both names without inheriting the outer hints. Keep pivot and statistics
switches independent, preserve role and aggregate dependencies on the
final statement, and leave predicate pushdown at the root. Entry 1 has
its own wrapper eligibility rules.

The stock PG19 preview defaults to off. Load `anvai_lake_fdw` before
planning and enable `lakehouse.cte_pivot` independently of
`lakehouse.agg_pullup`. Require a direct foreign input with the extension's
handler in the candidate CTE. Local tables can supply dimension rows.
Decline any direct foreign input with another handler. Core expands
partitions and inheritance children after this hook, so the stock adapter
also declines parent scans that may include descendants. Check the
partitioned relation kind or PostgreSQL's `has_subclass` flag when
inheritance is enabled. The flag can remain set after a child is dropped.
This conservative check avoids opening descendants. An explicit `ONLY`
scan still qualifies for the usual checks.

The scope check reads PostgreSQL catalogs at plan time. The FDW retains
its existing planning, mapping and execution rules. A generic plan can
survive a setting change or a metadata-only change such as renaming the
handler or detaching it from the extension. Run `DISCARD PLANS` in each
affected session or reconnect to apply the new policy to cached queries.
The role and `any_value` grant dependencies above replan automatically.

The [stock fixture](../../src/test/lakehouse/fixtures/stock-pivot-check.py)
uses five Iceberg v2 tables at pin 501 with position deletes. Compare q4
and q11 ordered rows and multiplicities with DuckDB, the disabled plan and
an explicit materialization fence. Require foreign scans, filtered
aggregates and the branch merge on the enabled queries. Check separate
heap, unrelated-handler and mixed-handler plans, including a foreign
partition and an inherited foreign child. Check that a discarded generic
plan no longer folds after the handler is renamed or detached. Repeat the
generic plan role and grant sequence used by the fork. This local
correctness check does not qualify a stock performance default.

The [SF10 stock PG19 comparison](modules/fixtures/tpcds-hotspots/stock-cte-sf10.md)
uses the original SQL for ordinals 4 and 11 and independently loaded
native tables. The opt-in pivot matched their ordered results in three
runs each. Both defaults reached a 90 s cap. Before changing the stock
default, evaluate consumer cardinality and producer spill separately
on these and adverse shapes. A LIMIT can stop a join early. Follow the
[sweep evidence rules](modules/06d-planner-statistics-sources.md#planner-evidence-in-a-sweep)
and the [result contract](modules/08c-tpcds-hotspots.md#returned-values-and-performance-qualification).

The [SF10 full-demand follow-up](modules/fixtures/tpcds-hotspots/stock-cte-demand-sf10.md)
crossed key estimation and pivot eligibility. A repeated leaf restriction
and a missing consumer distinct count can mask each other. Removing only
the redundant restriction made the outer join estimate much worse on
ordinal 78. Correcting both left temporary writes effectively unchanged.
Keep both experiments outside serving code. Before revisiting promotion,
measure the input joins and grouped producer separately, including
per-worker rows, group width and spill. Compare consumer error and actual
resource use at both limited and full demand. A planner estimate cannot
grant authority to skip data. Keep PostgreSQL-specific proof of predicates
and statistics access in the adapter.

### Shadow aggregation decision

**2026-12-27 · Owner decision.** Only the projected producer group
count from [06f](modules/06f-portable-planning.md#filtered-references-to-a-grouped-producer)
feeds the hash-versus-sort assessment. The later overlap diagnostics
never reached that decision. A change in a separate lookup plan does
not show a change in grouping priority. **Extend a diagnostic only
after showing that it changes the decision it serves.** The owner
closed the grouped experiment at #724. The [fixtures](modules/06o-grouped-controls.md)
remain frozen for replay. The selector stays frozen.

The [serial memory comparison](modules/fixtures/tpcds-hotspots/stock-cte-memory.md)
crosses aggregate and consumer methods on a synthetic pinned FDW table.
Only the sorted producer with a merge join stopped emitting groups early
under LIMIT. Hash aggregation spilled in five batches at the smaller
budget. Object requests and bytes stayed constant across all timed arms.
The limited merge latency ranking reversed as memory changed.

Use the [06f assessment](modules/06f-portable-planning.md#grouped-aggregation-shadow-assessment)
only to prioritize experiments. Keep the stock defaults. Record demand,
order, state assumptions, grants and both pressure and priority before
comparing outcomes. Use [08f](modules/08f-shadow-estimates.md) scope
rules for historical observations. Actual batches, rows, latency and
inclusive temp blocks are outcomes. Do not train full group counts from
a partially consumed producer or infer state size from output width alone.

The [partial stock SF10 replay](modules/fixtures/tpcds-hotspots/stock-aggregation-sf10.md)
shows why both estimates need calibration. On ordinal 78 a 321-group
estimate misses the scale of the hash state. The earlier full count
of 454,585 groups paired with either trial state size overstates the
observed peak. Keep historical and current inputs distinct, require
matching scope and decline a serving decision when the assumed footprint
changes the budget outcome. The run lost storage before closing pin
verification. Its provisional timings do not qualify a plan change.

The [paired dimension plans](modules/fixtures/tpcds-hotspots/stock-aggregation-sf10.md#two-restrictions-on-the-same-dimension)
show a second source of error upstream of the shared assessment.
Record whether an existing leaf restriction and a generated pivot
restriction cover the same discriminator set. Keep the original predicate
and all security quals. A future PostgreSQL experiment may omit only a
generated restriction proven redundant under the actual operators, types
and NULL semantics. Retain it on uncertainty. The portable assessment
takes group and memory estimates and has no SQL rewrite authority.
Qualify the experiment against unchanged results, pruning, requests,
temp traffic and latency before changing any default.

The [offline grouped CTE profiler](../../scripts/perf/grouped_cte.py)
matches one aggregate producer to its self-join consumers by the binding
in EXPLAIN. Record per-loop rows, estimates, loops, filter removals and
join methods and types in the profile. A path of left and right inputs
locates each node without carrying names or filter text. Missing counts
stay unknown. A LIMIT can stop a consumer early. These fields describe
the observed execution and cannot supply a complete domain by themselves.

For a simple inner equality join without a residual, compare the product
of estimated input rows divided by estimated join rows across siblings.
A repeated ratio near PostgreSQL's default distinct count of 200 suggests
a missing estimate. Check the plan and the host's available statistics
before drawing that conclusion. In particular, the stock FDW lacks the
fork's CTE statistics hook. Test the propagation of authorized key
statistics through grouping separately from the effect of removing a
duplicate filter. A group key containing multiple columns does not imply
that any individual join column is unique.

The [grouped key projection](modules/06f-portable-planning.md#filtered-references-to-a-grouped-producer)
tests whether a complete key sample can separate four errors in a
repeated CTE. Compare producer groups, reference filter selectivity,
distinct-key overlap with duplicate fanout and the remaining join
predicates. Test on disjoint keys. Keep full-query plan estimates out
of held-out comparisons unless they have the same demand and scope.
Use measurements only for controlled sensitivity tests. The grouping
decision has no authority to issue probes, collect new events or change
a PostgreSQL plan.

In the [disjoint SF10 key replay](modules/fixtures/tpcds-hotspots/stock-grouped-keys.md),
group errors stayed below 0.3% but join errors were larger. Independent
reference selectivity was often more accurate than sample overlap on
these inputs. Retain both baselines and test correlated filters and
duplicate fanout before considering a selector.

The [saved-plan replay](modules/fixtures/tpcds-hotspots/stock-grouped-keys.md#reusing-existing-statistics-and-saved-plans)
used catalog statistics and prior per-filter counts without a new object
request. Two of three actual overlaps fell outside the independent
model's range. Keep the [06f bounds](modules/06f-portable-planning.md#bounds-from-a-saved-grouped-execution)
diagnostic. The [stock capture control](modules/fixtures/tpcds-hotspots/stock-grouped-capture.md)
then tested later executions under
[matching scope](modules/08f-shadow-estimates.md#grouped-execution-inputs).
Aligned and disjoint filters gave identical marginal counts. The prior
join count repeated exactly under fixed bindings and snapshot. Capture
added no object requests in that control. Leave serving unchanged.
The [binding and snapshot control](modules/fixtures/tpcds-hotspots/stock-grouped-capture.md#changing-one-binding-or-snapshot)
withheld historical counts after either changed. With a matching scope,
[certified equality](modules/06f-portable-planning.md#strict-equality-filters-on-grouped-outputs)
resolved repeated and disjoint filters on one grouped output. Unrelated
outputs still require overlap evidence. The subsequent
[PG19 planner observation](modules/fixtures/tpcds-hotspots/stock-grouped-capture.md#checking-postgresql-expression-trees)
admitted five of 28 shapes and declined the remaining 23. Only checked
expression identities and counts enter the portable calculation. The
literal control uses statement-local constants. The
[prepared execution control](modules/fixtures/tpcds-hotspots/stock-grouped-capture.md#prepared-executions-and-a-parameter-check)
binds values afresh for generic and custom plans. A separate explicit
SQL condition on the two parameters saved 21 of 100 object GETs in
automatic mode. PostgreSQL also chose more custom plans. This is a
diagnostic opportunity. No serving rewrite is enabled.

The [PostgreSQL shadow decision](modules/06f-portable-planning.md#necessary-parameter-equality-in-shadow)
requires certified skip safety. In the [paired guard control](modules/fixtures/tpcds-hotspots/stock-grouped-guard.md)
a forced condition suppressed a real producer error. Each safe conflict
saved seven object GETs. Moving the only conflict from last to first
raised the guarded automatic arm from six to eleven planner calls.
Conflict frequency alone cannot price this choice.

The [untimed attribution](modules/fixtures/tpcds-hotspots/stock-grouped-guard.md#untimed-request-attribution)
identified metadata JSON, the Avro manifest list and the Avro data
manifest on each skipped scan. No Parquet body was fetched. Dynamic
planning could also contact the catalog. Account for these separately.

The [held-out consumer control](modules/08f-shadow-estimates.md#held-out-grouped-consumer-counts)
recovered 48 of 48 individual counts on new parameter pairs with
previously seen unary filters. The same-output cases gave 16 exact
joins. On different outputs, equal marginal counts admitted both zero
and 32 matches. Keep the feasible interval and test joint evidence
before proposing point estimates. These execution-time observations
cannot retroactively inform a cached generic plan.

The [common-subset control](modules/fixtures/tpcds-hotspots/stock-grouped-joint.md)
resolved all eight synthetic cross-output cases at full coverage.
Partial coverage left wide intervals on six SF1 and SF10 populations.
Price the cost of obtaining aligned evidence independently. The
[existing-pass control](modules/fixtures/tpcds-hotspots/stock-grouped-pass.md)
matched statement I/O across four arms and recovered all eight
intersections at full coverage. On a separate local lookup one
partial interval preserved the same PostgreSQL join shape throughout,
while another crossed a plan change. Abstain on a change, missing
evidence or possible zero. A stable operator sequence by itself does
not establish the fastest plan. Keep planner overrides disabled.

Next, check a representative distribution of prepared statement lifetimes,
early conflicts, plan origins and cache states in shadow. Compare total
elapsed time and API attempts at matched results. Include verification
and decision overhead before proposing any serving threshold. Keep
guard selection and consumer recurrence with PostgreSQL. Use the
[shared arithmetic](modules/06o-portable-advice.md#cumulative-work-arithmetic)
only for components with stable repeat behavior. A buffered CTE rescan
does not establish another storage pass. Keep
[filtered rescans](modules/fixtures/sf10-gap/README.md#filtered-cte-rescans)
separate from single-pass observations.

Hold the input joins and worker topology fixed on real shapes where
possible. Measure both demands, worker skew, sort and hash peaks, and
regressions under concurrent load. Qualify each host separately with
matched results, pins and I/O. The shadow result has no authority over
path costs, execution, reader admission or data access.

### Joined-input extension to entry 1

TPC-DS q35 has a scalar aggregate in a top-level WHERE conjunct. The
planned Join Filter can evaluate it before the outer date restriction.
The extension's matcher accepts the q35 form of a strict numeric comparison,
a scaled numeric AVG over two foreign inputs, local comparison conjuncts,
and one integer equality connecting the inner group key to an outer
fromlist member. The grouped input keeps the original FROM relations,
permissions and local predicates. Built-in comparisons require a resolved
collation where applicable. The admitted date-plus-interval bound uses
constants within the supported date and day-offset ranges. Duplicate join
matches still contribute to AVG. Empty groups, NULL correlation keys and all-NULL amounts reject
the original comparison and the rewritten predicate. The join attaches at
the outer key's own fromlist member. Explicit outer-join ON cases require
separate proof.

On the fork an input may also be a table of the extension's `lakehouse`
access method: a managed table's data is Iceberg, and the rewrite reads
no relation the ordinary plan does not read, and none more than once
beyond what the ordinary plan reads (the per-row SubPlan's rescans become
one grouped read; when no outer row reaches the SubPlan the ordinary plan
reads the grouped input not at all and the rewrite once) (2026-12-17). Heap inputs
keep stock planning.

The one-source entry 1 shapes require a built-in integer or bounded decimal
AVG over a plain column. For q1, the bounded decimal may come from SUM
of a bounded decimal column in the shared CTE. The qualified q1 and q6
scale is multiplication by the decimal constant 1.2. The outer predicate
compares numeric values with a strict built-in comparison. Empty-input
COUNT, floating-point AVG, arbitrary arithmetic, NULL-absorbing expressions,
and an ORDER BY inside the scalar aggregate keep their ordinary SubPlan.
The grouped key uses the original strict built-in equality and collation. A volatile
expression anywhere in the statement makes the matcher decline because
the rewrite can change evaluation counts even when the returned rows agree.

The PostgreSQL adapter in `agg_pullup.c` validates a candidate before
applying it. The decision point receives the original query and a validated
match in the planner's memory context. The candidate can supply the remedy
identity and supported shape to a future selector. Cost and telemetry may
choose to apply it or keep the ordinary plan. They cannot bypass its match.
Keep CTE statistics, cardinality inputs and execution receipts in their
existing collectors. Python and ProximaDB consume the shared physical reader
through the owned-batch seam and use their host's planner. [Embedded reader
contract](modules/02d-embedded-published-reader.md)

The fork and the stock PG19 extension use the same entry point, with
`lakehouse.agg_pullup` on by default in both (stock since 2026-12-17).
Load the extension library before planning queries in a benchmark backend.

The planner hook sees the top-level query only. A wrapper that adds nothing
of its own (`SELECT count(*) FROM (<query>) q`, the shape every harness and
report uses) plans the inner query by itself, so the rewrite descends
through such wrappers: one subquery in the `FROM`, no conditions of its
own, as deep as they nest. Volatility is checked once over the whole
statement before any wrapper is entered, so a volatile expression in the
wrapper itself (its target list, a nested wrapper's target list, its
`HAVING`) keeps every SubPlan the statement holds. Without this, on SF10
`smoke10`,
`SELECT count(*) FROM (<q1>) q` kept the per-row SubPlan and did not finish
in 200 s while plain q1 took 1.1 s: the CTE behind it is estimated at 13,866
rows and holds 539,554 (PostgreSQL sizes a key-to-foreign-key join by the
key side's distinct count, filtered or not), and that underestimate turns
into nested loops only when the SubPlan is in the plan.

On the SF1 LAN fixture, q35 returned `16752.74` with the matcher enabled and
with it disabled under the date-first control. The grouped aggregate
executed once. The enabled fork run took 4.49 s, 15 HEADs and 248 range GETs
(17,770,273 bytes). The date-first correlated fork control used 111 HEADs
and 1,944 range GETs (150,516,417 bytes). These are single-sample results
with AUTO growth on the same local server and dataset. The disabled arm
used explicit join order and session planner settings to reach the
17-loop reference shape. The stock PG19 extension returned the same value
in 4.60 s. The planner regression fixture compares duplicate bags and
covers NULL amounts, missing groups and unsupported correlation.
[Attribution control](21-cache-performance-plan.md#q35-plan-attribution) ·
[Planner fixture](../../src/test/lakehouse/fixtures/agg-pullup-check.py)


The q4 CTE statistics smoke records CTE row estimates and observed join
nodes from JSON EXPLAIN with the hook enabled and disabled. It checks the
exact result in both modes. Join selection remains cost-based at this
fixture size. [Fixture](../../src/test/lakehouse/fixtures/cte-stats-check.py)

### Entry 4. Positive membership in a self-join

**Cost-selected by default on the fork and loaded stock FDW.** A self-join on a repeated
key can expand a scan into millions of pairs that every consumer reduces
back to a set of keys. In the SF10 q99 observation, 7.2 million inputs
produced 74.79 million pairs for 600,000 qualifying keys. The matcher
uses the query tree. No relation names, query IDs, benchmark constants
or telemetry tables participate in the decision.

**Proof.** For a non-NULL integer key, a pair with strict equality on
the key and strict inequality on an integer value exists exactly when
the group has at least two distinct non-NULL values. A NULL key never
matches. Preserve one copy of each qualifying key using
`WHERE k IS NOT NULL GROUP BY k HAVING count(DISTINCT v) > 1`.
A positive `IN` in a top-level conjunction observes only whether a match
exists, including when the subquery first intersects the keys with
another input by equality. No consumer observes the original payload or
multiplicity. The outer rows retain their original multiplicities.
Preserve both permission records, replace unused payloads by typed NULLs
and leave all consumer predicates intact.

**Admission.** Require one nonrecursive CTE with default materialization,
at least two references and exactly two aliases of the same
lakehouse table, foreign or managed. Its only predicates are `a.k = b.k` and
`a.v <> b.v` in either order or direction. The output starts with the
key and can include the compared values. The key and value independently
support int4 or int8. Every reference must be accounted for by a direct
positive membership test or the equality intersection above. Require
flat lakehouse inputs throughout, supported local comparisons and
a single aggregate result row using count(*), count of distinct keys
or numeric sums of columns. A bare count wrapper is transparent.
Decline volatile expressions, payload readers, negative membership,
explicit materialization directives, security barriers, row security,
virtual columns, inherited children, sampling, time travel overrides
and malformed pins. Check execution privileges before costing or
rewriting. Track role and function grant dependencies on prepared plans.

**Visibility.** Accept a positive table pin or, for ordinary unbound
foreign tables, an absent pin. The latter selects the current table at
execution. The two producer aliases share a relation, selector and
invoker. One physical scan supplies both values to the grouped producer.
Keep both permission records. A prepared plan stores no current snapshot
and reopens the producer on execution. Independent outer scans retain
their own visibility rules. This does not guarantee that separate opens
across a concurrent publish see the same snapshot. The rewrite requires
no cache hit. A bound server still requires a pin. Managed tables are
[served by the same rule](#managed-membership).

A current producer uses column marginals only. Never reuse a paired
summary without the producer pin, even when a different input is pinned.
The separate grouping path estimator retains its pin requirement.

**Selection.** The shared planner hook applies legal alternatives before
calling the next planner once. In `auto`, use the current planning cycle's
statistics provider, or the local catalog in recorded mode.
A scoped UUID-bound table with a table-level snapshot pin
uses recorded estimates for this comparison even under dynamic mode.
It has no remote planning head. A failed dynamic lookup on an unscoped
table still declines. Both sources require table-level SELECT for early
costing. Column-only grants keep the original
plan and its ordinary permission checks. Missing row or distinct counts
also keep the original. For the marginal fallback, for each
column, estimate the probability that two non-NULL draws agree by
summing squared most-common-value
frequencies conditional on non-NULL and distributing the residual mass
uniformly. Use reciprocal distinct count when frequencies are absent or
inconsistent. With N non-NULL keys, D distinct keys, key and value
agreement probabilities K and V and non-NULL value fraction p, estimate
N² × K comparisons and (N² × K − N) × p² × (1 − V) surviving pairs.
When available, [measured pair costs](#paired-group-estimates) replace
N and both work counts in the dispatcher. In this case use the distinct
counts without clipping them to a sampled non-NULL population. Even an
all-NULL sample can miss live values seen in the full refresh. A constant discriminator
still declines. Charge the grouped
producer for sorting N projected rows and processing up to D output
groups. Compare CPU, shared materialization and one traversal per
consumer in PostgreSQL cost units using `cost_sort`, `cost_material`,
tuple widths, `work_mem` and the server cost settings. With measured
pair costs, charge the join for the extra foreign scan on N live
non-NULL key rows, using the FDW serial scan cost and its standard
rows-to-pages estimate. The first scan is common. Charge each measured
same-key match one `cpu_tuple_cost` and one `cpu_operator_cost` to
visit the tuple and test the inequality. This follows the residual
qualification step of PostgreSQL's `final_cost_hashjoin`. Only surviving
pairs incur spool and consumer costs. Marginal costing retains its
original proxy of tuple CPU on output pairs and no scan credit.

With measured costs and hash joins enabled, estimate the input work
of a serial hash join using PostgreSQL's `initial_cost_hashjoin`.
Model one equality with N rows on each side and the projected width
of key plus discriminator. Set both path costs to zero so the extra
scan is charged only once. Core charges a build insertion per inner
row and one hash computation per row per side. When its table sizing
predicts multiple batches, it charges one sequential write and read
per side. This uses `work_mem`, `hash_mem_multiplier` and the server
cost settings. The CTE spool width can differ from the input width.
Skip this input charge when hash joins are disabled or N is zero.

These estimates precede physical path selection. The chosen join
method, actual batch count, NULL distribution, parallelism and cache
reuse can change the costs. A disabled sort, nonfinite cost or tie keeps
the original. The comparison estimates incremental work. Residual skew,
key/value dependence, stale recorded statistics, deletes and partial consumption can change the actual break-even point.

**Execution and verification.** PostgreSQL plans the selected SQL tree.
The existing scan, file tiles, delete handling, sort and aggregate paths
supply the physical work. This decision needs no new scheduler, reader
kernel, background collection or extension SQL upgrade. Automatic selection requires the admission and cost checks above.
Use `off` for a control and `force` for diagnostics. The
[shared fixture](../../src/test/lakehouse/fixtures/grouped-membership-check.py)
checks both hosts, mixed widths, NULLs, duplicates, deletes, role changes,
request counts, absent statistics, a hot key and plan reversals. Future producers
can reuse the same work comparison only after their own proof.

**Pinned q99 on the stock FDW.** With explicit snapshot IDs on all five
inputs, the stock PostgreSQL 19 backend explicitly loaded `anvai_lake_fdw`
before its first EXPLAIN. With the hook active, `auto` selected the grouped
producer at SF1 and SF10. The original pair join had seven foreign scan
nodes. The selected plan had six and used sorted `count(DISTINCT v)`.
A diagnostic SQL alternative used hash aggregation with `min(v) < max(v)`.
The three executed arms matched the archived row count and result digest at each scale
and returned the same PostgreSQL types. The `force` setting contributed
an EXPLAIN plan only. The local rig used one backend per scale,
dynamic statistics, fresh foreign relations and a warm private range cache.
The table gives medians and min–max ranges in seconds for three cyclic
timed samples per arm. The final column counts retained Parquet validation
attempts per timed execution.

| Scale | Original (off) | Planner (auto) | Explicit extrema | Probes in each arm |
|---|---:|---:|---:|---:|
| SF1 | 3.066 (3.066–3.097) | 0.929 (0.921–0.945) | 0.885 (0.881–0.888) | 7 |
| SF10 | 29.406 (29.261–29.855) | 4.605 (4.586–4.638) | 4.618 (4.548–4.653) | 32 |

The rig used Lakekeeper for the catalog and Garage for S3-compatible storage.
Conditional validation probes reached Garage in every timed arm.
At SF10 the two grouped timing ranges overlapped. Keep the existing
grouped producer for this geometry. The sparse and skewed controls below measure selection under concurrent
reads, including object requests and spill at a fixed memory budget.
These timings cover explicit pins and a serial reader. Total object-store
cost and the effect of an access lease require separate measurements.
[Execution receipt, plan evidence and result identities](modules/fixtures/pinned-q99-membership.json).

**Default qualification on the fork.** With two warmed sessions on the same
release build, explicitly pinned SF10 q99 took 32.043 s (30.549–33.234) with the
pair plan and 2.806 s (2.740–3.133) with automatic grouping. These are medians
and min–max ranges of three timed pairs. OFF ran first in pairs one and
three. AUTO ran first in pair two. All six executions matched the archived
one-row result. Across the three timed executions per arm, logical range
reads totaled 201 with OFF and 226 with AUTO. Each range delivered one
byte. The reference price model covers the 147 billed seconds of the paired
pass, from setup of the temporary attachments through their removal,
including warmups. It gives $0.01934 Spot or $0.05472 On-Demand for
this interval. Rig startup and shutdown, billed GET, HEAD and LIST
attempts, and the complete deployment cost remain unmeasured.
In a separate check on the 103 analyzed, catalog-current SF10 statements,
EXPLAIN plans with costs omitted agreed between off and auto for all 103
in each statistics mode. At the time of that check, the default
considered only the pinned membership shape. Paired-statistics collection and the experimental empty-set
guard are separate.
[Fork samples, snapshot IDs and cost scope](modules/fixtures/sf10-membership-default.json).

#### Managed membership

**2027-01-01 · Owner decision.** A managed and a foreign table hold the
same Iceberg data, and the same query takes the same path. Only the
lifecycle differs. (Dropping a managed table removes its local state today. Its
published data stays in the catalog and the object store.) So one matcher,
one cost comparison and `lakehouse.grouped_membership` serve both, alone or
mixed in one statement, on the fork and in the managed extension of the
PostgreSQL 19 package.

| Question | Answer for a managed table |
|---|---|
| Is the rewrite legal? | The proof above speaks of the rows that a statement sees. It needs no pin, no common snapshot and no file identity |
| Rows of this transaction | Its scan adds what the transaction inserted and leaves out what it deleted or truncated, as either scan of the pair would |
| A publication while the statement runs | Each scan of a capture-bound table chooses its own snapshot and takes committed rows that are missing there from this server. The rows are the same in every scan, the snapshots need not be. An unbound table asks the catalog once per statement, with `lakehouse.reuse_scope` at its default `statement` |
| Row security | Declined, for the owner too |
| A cached plan | Keeps no snapshot, attachment or staged row. Enabling row security or changing a grant on a comparison function plans it again |
| Costs | Column estimates of the configured statistics source. Paired counts stay with pinned foreign tables |
| A staged table | Keeps what its last `ANALYZE` recorded, also with `stats_source = dynamic`, as in ordinary planning. Rows staged since then can make the chosen plan the slower one. They cannot change an answer: the estimate only chooses between two plans that are right for any rows |
| A capture-bound table | `auto` leaves it alone with `stats_source = dynamic`, the default. It takes no `ANALYZE`, so with `recorded` too unless statistics were restored into it. `force` rewrites |
| A query left alone because of its cost | Keeps the plan that it has with the setting off, and the join filters of its scans. This holds for foreign tables too. The plan is safe for every role, so a cached one is not made again for another. The estimate needs `SELECT` on the whole table: a plan cached for a role with column grants alone is kept for a role that would have got the grouped one, which costs speed and no answer. A rewritten plan and one that a missing function grant kept out depend on the role, and [keep their filters too](modules/02d-embedded-published-reader.md#plans-that-depend-on-the-role) |

[One fixture](../../src/test/lakehouse/fixtures/managed-membership-check.py)
compares `off`, `auto` and `force` with counts that Python forms, over
changes of the transaction, cached plans, roles, row security and parallel
plans. [Another](../../src/test/lakehouse/fixtures/capture-membership-check.py)
publishes between two scans of one statement under capture, and the
[staged fixture](../../src/test/lakehouse/fixtures/managed-staged-scan-check.py)
does so without capture.

#### Sparse and skewed keys under concurrent reads

On the same 8,192 live rows, one integer column had a single duplicated key
and another had 768 rows sharing one key. Both columns spanned 0–8191.
For the hot key, one discriminator cycled over seven values and a second
assigned the same value to every row of that key. The two discriminators
had identical value histograms over the table. The outer count was 2 for
the sparse key, 668 for the mixed hot key and 0 for the single-value hot
key. Every reader matched its independent DuckDB result.
The pinned Iceberg v2 fixture at snapshot 501 position-deleted a duplicate
of row 512. A preflight read saw one copy. With the extra copy present,
the sparse and mixed reference counts increased to 3 and 669.

The stock PostgreSQL 19.0 FDW was preloaded on a disposable server. It used
dynamic planning statistics, 4 MB `work_mem` per operation, hash memory
multiplier 2, and zero parallel workers per gather. Reader sessions set
`lakehouse.skip_file_head=on` to use the normal manifest-length file open
and `lakehouse.instance_cache=off` with a 16 MB private range cache. One or two independent
backends executed the same query. Each arm received one warmup, followed
by three cyclic timed batches. Times below are median (min–max) batch wall
milliseconds, from the first client starting to the last returning its rows.
All timed two-reader intervals overlapped. The spill column reports batch
temporary-file bytes with `auto`, from isolated database counter deltas.

| Key | Local stats | Readers | Off | Auto | Force | Auto plan | Auto spill (bytes) |
|---|---|---:|---:|---:|---:|---|---:|
| sparse | fresh | 1 | 13.1 (13.0–13.6) | 12.6 (12.4–13.0) | 12.2 (12.1–12.3) | pairs | 0 |
| sparse | fresh | 2 | 18.0 (17.7–18.7) | 18.4 (17.2–19.0) | 18.4 (17.9–20.1) | pairs | 0 |
| sparse | analyzed | 1 | 15.0 (14.4–15.8) | 14.9 (13.9–15.1) | 13.5 (13.2–14.4) | pairs | 0 |
| sparse | analyzed | 2 | 21.6 (20.8–21.8) | 21.0 (20.8–23.3) | 21.7 (21.0–22.8) | pairs | 0 |
| hot mixed | fresh | 1 | 161.8 (161.4–172.9) | 167.4 (167.1–176.5) | 14.2 (12.4–14.2) | pairs | 31,485,796 |
| hot mixed | fresh | 2 | 173.6 (169.9–175.2) | 172.4 (167.5–178.2) | 20.4 (19.4–20.4) | pairs | 62,971,592 |
| hot mixed | analyzed | 1 | 230.4 (228.9–241.8) | 15.7 (14.4–18.7) | 14.5 (13.9–14.8) | grouped | 0 |
| hot mixed | analyzed | 2 | 344.4 (312.9–426.2) | 40.5 (36.3–45.6) | 43.1 (36.3–74.3) | grouped | 0 |
| hot single | fresh | 1 | 28.8 (27.9–30.2) | 29.3 (28.8–29.4) | 11.8 (11.7–12.7) | pairs | 0 |
| hot single | fresh | 2 | 33.4 (31.1–35.0) | 33.9 (31.7–34.2) | 15.9 (15.4–17.1) | pairs | 0 |
| hot single | analyzed | 1 | 70.6 (39.9–85.0) | 19.1 (12.2–25.1) | 12.5 (10.7–31.7) | grouped | 0 |
| hot single | analyzed | 2 | 37.9 (35.7–58.5) | 17.3 (16.6–23.1) | 16.4 (16.3–22.2) | grouped | 0 |

On a fresh table, `auto` kept the pair join for all three geometries.
With two readers on the mixed hot key, forcing grouping reduced median
batch time from 172.4 to 20.4 ms and eliminated 62,971,592 bytes of spill.
After `ANALYZE`, `auto` selected grouping on both hot-key queries.
The single-value hot key produced no unequal pairs; even the original
join spilled zero bytes. The sparse-key timing ranges do not establish
a general crossover.

For the mixed hot key, two pair-plan readers issued 36 object GETs
and received 204,318 object payload bytes. Two grouped readers issued
34 GETs and received 202,948 bytes. The single-value control used 28
and 26 GETs respectively. Every timed batch issued one REST catalog GET
per reader and zero object HEADs or LISTs. These object counts include
metadata, data and delete files.

Automatic selection retains the pair plan when evidence is insufficient.
Row count and key bounds alone
cannot distinguish the sparse and hot keys. The [paired planning check](#paired-group-estimates)
below tests existing pin-bound statistics and accounts separately for
collection, planning and execution.

The [runner](../../scripts/perf/grouped_membership_matrix.py) uses the
repository’s local REST and object fixture at base commit `b3065271134`
with the response meter added alongside this receipt. The stock module
SHA-256 was `2ef2e33090802ffba762bca537fa575107ddbff0ea8fd7390822acca959a796b`.
DuckDB 1.4.4 supplied the result oracle; PyArrow 20.0.0 and Avro 1.10.2
wrote the fixture. Run the script with the stock installation’s `--bindir`,
installed FDW `--module`, and a CSV `--output`. The
[batch receipt](modules/fixtures/grouped-membership-contention.csv) records
warmups, results, plans, elapsed times, client overlap, spill and requests.
Object bytes count accepted response payloads. Cloud compute, storage,
network and request charges are unpriced for this local process and fixture.

### Paired group estimates

The number of distinct keys and the frequency of each value do not
determine how many keys have multiple values. With the same marginals,
every key can map to one value or to both. When
[`lakehouse.group_estimates`](08-maintenance.md#42-estimate-groups-with-multiple-values)
is on, an explicit two-column refresh measures this property in the §6.5
key sample. For each retained non-NULL key, count rows and keep
frequencies of up to four distinct non-NULL values. A fifth marks
overflow but still counts as a success for group survival. All-NULL values
contribute no success. The rank cutoff only falls, so a key present at EOF
has been tracked since its first occurrence. Repeated rows and repeated
files containing the same key give it no extra votes.

**Pin-bound planning and request accounting.** A stock PostgreSQL 19.0
experiment reused the 8,192 live rows above, with a UUID-scoped foreign
server and an explicit table pin. Each command ran in a new backend with
the FDW preloaded. A newly created relation had no paired evidence.
Calling `refresh_distinct` before `ANALYZE` returned SQLSTATE 55000
without contacting either origin. After `ANALYZE`, a two-column refresh
provided the following inputs to the existing `auto` dispatcher.

| Geometry | Equal-key comparisons | Unequal pairs, marginal / paired | Qualifying keys, marginal / paired | Plan, marginal / paired |
|---|---:|---:|---:|---|
| Sparse | 8,194 | 2 / 2 | 8,191 / 1 | pairs / grouped |
| Hot, mixed values | 597,248 | 504,905 / 505,562 | 7,425 / 1 | grouped / grouped |
| Hot, single value | 597,248 | 504,905 / 0 | 7,425 / 0 | grouped / grouped |

The marginal and paired arms used the same refreshed columns, with
`group_estimates` off and on respectively. DuckDB independently counted
the comparisons, unequal pairs and qualifying keys. Every paired count
matched on this small domain. All 21 planning-only EXPLAINs made zero
catalog and object requests, including separate dynamic and recorded
controls. Replacing the pair on the same key discarded the old pair.
Appending one row made the previously single-valued hot key qualify on
snapshot 502. Planning at that pin discarded the pair collected on 501.
Execution returned 669 on the child and zero after restoring the parent,
matching both oracle counts. The parent plan again used its stored pair.

Collection and execution have separate costs. `ANALYZE` used 26 object
GETs and two catalog GETs. Each subsequent pair refresh used 12 object
GETs plus one catalog GET. With dynamic statistics, one matched execution
per arm used the following object GET counts and response payloads.

| Geometry | GETs, marginal / paired | Bytes, marginal / paired | Result count in both arms |
|---|---:|---:|---:|
| Sparse | 20 / 18 | 111,345 / 108,222 | 2 |
| Hot, mixed values | 18 / 18 | 103,912 / 103,912 | 668 |
| Hot, single value | 14 / 18 | 54,651 / 100,841 | 0 |

For the single-value case, separate EXPLAIN ANALYZE runs showed that
both plans scanned all producer rows. The marginal plan never opened
the outer `signals` scan. The paired plan opened it and returned one
row from that scan. Both queries returned the correct count of zero.
An estimate of zero cannot authorize skipping the exact predicate.
Keep paired refresh explicit and budgeted. Before promoting it, qualify
a plan that checks the built membership set before opening an expensive
outer scan, with nonempty controls and total request costs. There is no
automatic fresh-table bootstrap from these measurements.

The [replay](../../scripts/perf/grouped_membership_pair_evidence.py) uses
the local HTTP and Iceberg fixtures at commit `a2b5c419f28`, DuckDB
1.4.4, PyArrow 20.0.0 and Avro 1.10.2. The [phase receipt](modules/fixtures/grouped-membership-paired-planning.json)
identifies the stock module, oracle counts, EXPLAIN inputs, observed
requests and execution results. Client elapsed time includes connection and
session setup for each command. No cloud launch, storage, network or
billed request costs were observed.

**Checking for an empty membership set before the outer scan.** The
[scale replay](../../scripts/perf/pinned_membership_guard.py) holds the grouped
producer, both positive membership consumers and the final aggregate fixed.
One arm adds an uncorrelated `EXISTS` on the shared set to the outer WHERE.
The ordinary q99 producer returns keys. An empty control restricts its
input to one warehouse before applying `count(DISTINCT warehouse) > 1`.
Both plans must still compute the aggregate. Its result on empty input is
one row containing `(0, NULL, NULL)`.

The stock PostgreSQL 19 FDW read the ten table pins from the earlier q99
qualification through Lakekeeper and Garage. The running containers on the
rig’s configured catalog and storage ports were inspected for this replay.
The observed digests matched the [reference fixture](modules/fixtures/pinned-q99-membership.json)
for Lakekeeper `quay.io/lakekeeper/catalog@sha256:2512eb398e30289b42259d9d24971a109619bd762ecb21b22c1d667d9e4bf0ed`
and Garage `dxflrs/garage@sha256:fdb8272fcbe643eef830ee17874d5d4ed623a86501f1acbac8012583113b1c26`.
Each scale used one backend, fresh foreign tables, dynamic statistics,
a 256 MB backend cache and 4 MB `work_mem`. A dedicated HTTP observer counted signed object requests and
response bytes, including validation reads. Catalog traffic, compute and
cloud charges were outside its scope. After one warmup per arm, three
timed pairs placed the grouped arm first, then the guarded arm, then the
grouped arm. A 120-second statement timeout retired that arm for the case.
Incomplete traces retain response counts and bytes
by operation, HTTP status and signing status, including responses visible
at cancellation. Attempts without an observed response are unmeasured.
Separate EXPLAIN ANALYZE runs for completed arms
recorded foreign scan loops, join rows and temporary blocks. The elapsed
times include execution and fetching the result.

| Scale and producer | Grouped median (min–max), s | With guard (min–max), s | Object GETs, grouped → guard |
|---|---:|---:|---:|
| SF1 q99 | 0.514 (0.501–0.527) | 4.392 (3.434–4.613) | 22 → 22 |
| SF10 q99 | 3.418 (3.376–3.426) | warmup timed out at 120 s | 50 → 50 observed before cancellation |
| SF1 empty control | 0.260 (0.260–1.302) | 0.255 (0.215–1.254) | 21 → 18 |
| SF10 empty control | 0.738 (0.728–0.745) | 0.677 (0.671–0.690) | 48 → 45 |

In every completed timed sample the signed object response bytes equaled
the GET count. The observer saw zero HEADs or LISTs in those samples.
All completed results matched the expected digest and PostgreSQL types.
The timed-out warmup has neither a result nor a latency median. Latency
on the empty controls is sensitive to run-to-run variation. Three fewer
GETs per empty execution reproduced at both scales. At the repository’s
[frozen S3 Standard GET rate](../../scripts/perf/aws-cost.md#price-snapshot-and-assumptions),
three fewer GETs would save $1.20 per million such empty executions. This
models only the observed successful object GETs. The local rig has no
cloud allocation, billed launch interval, measured storage residency, or
network tariff. Catalog requests, retries and full request attempts across
setup, warmup, cancellation, profiles and teardown have incomplete coverage.
Neither Spot nor On-Demand total cost or cost per correct result is known.

At SF1 the ordinary producer returned 60,000 keys. Its guarded plan
had an inner nested loop returning 240,000 rows. Both arms wrote 2,299
temporary blocks and read the same object bytes. The SF10 grouped plan
returned 600,000 producer keys. After the timeout, planning-only EXPLAIN
estimated one row from each of two inner nested loops in the guarded plan.
Their actual cardinalities on SF10 are unknown. On empty inputs the guarded plan checked
the built set and skipped every outer foreign scan at both scales.

Keep the general SQL guard out of the automatic rewrite. A next candidate
is to check exact emptiness when the executor already builds the membership
set before its probe. Qualify that path against the same nonempty inputs
and require that it preserve their join order and latency. A zero estimate
alone cannot skip an outer scan.

The [SF1 receipt](modules/fixtures/membership-guard-sf1.json) and
[SF10 receipt](modules/fixtures/membership-guard-sf10.json) record every
sample and the separate profiles. The stock module was built at
`b1e667abe7a` and the runner was synchronized to `109a31399c4`. The reader
sources, fixture dependencies, q99 SQL and reference pins were identical
across the two revisions.

Let S count retained keys, P count successes and D be the refreshed key
distinct estimate. Use P for an exact domain, including D = S = P = 0. For a truncated domain
use D × (P + 0.5) / (S + 1), adding a half observation per outcome to
avoid inferring certainty from a sample. This assumes representative
hash ranks. Adversarial keys and rare events can give poor estimates.
Use these survivors for the grouped spool and its readers. Keep the CPU
charge for processing all groups.

**Unequal pairs.** Two groups with the same size and two distinct values
can produce very different amounts of join work. A 4:4 split emits 32
ordered pairs. A 7:1 split emits 14. For each non-NULL key k count all
live rows n, those with non-NULL discriminator m, and the frequency
f(v) of each non-NULL value. The dispatcher charges the sums over keys
of n² comparisons and m² − Σ f(v)² emitted pairs. The subtraction excludes
self-pairs, duplicates with equal values and NULL comparisons. These are
logical work estimates. PostgreSQL still estimates and plans the original
join if selected. No generic join hook or semantic rule uses the estimate.

Count the full live stream during the same refresh, including discarded
key ranks. A single hot key missed by bottom-k can dominate quadratic
work. Keep bounded frequency tables for keys and (key, value) pairs.
While both fit 32,768 entries, accumulate the counts directly. Each new
row adds 2n + 1 comparisons and, for a non-NULL value, 2(m − f(v)) pairs
using the prior counts. On the first overflow fold both tables including
the crossing row into signed counters, release the tables and continue
in that representation. Only the rounded costs persist.

The dense representation uses three lanes of 32,768 signed 64-bit
counters per frequency distribution (2.25 MiB total). Use disjoint
16-bit slices of the key rank or mixed pair hash for bucket and sign.
Sum the squared bucket counts in double precision. Under random signs,
the cross terms cancel in expectation. Different lanes can disagree and
the fixed hashes give no worst-case error guarantee. Use the median per
work count only when all three pair differences exceed 5% of their
respective m² sums and both spreads are at most 20% of their medians.

**Small differences.** When all three absolute differences are at
most 5% of their respective m² sums, estimate pairs directly from
the retained keys. For each frequency f add twice f times the sum of
the preceding frequencies. Scale the sample total by N divided by
sampled rows. With no observed pairs, use half the mean eligible
ordered pairs per sampled key (Σ m(m − 1) / S) before scaling. This
avoids inferring zero from a sample. Keep the full-stream median for
comparisons and require its ordinary spread check.

Require complete sampled histograms and positive eligible work.
Reject if any one key contributes over 5% of sampled n², sampled pairs
exceed 5% of sampled m², or the scaled n² or m² sum differs from any
corresponding lane by more than 5% of that lane. This screens for a
missed hot key without guaranteeing detection. Rare changes or skew
in the unequal pairs alone can still bias the estimate. Mixed regimes
across lanes decline. These thresholds have no statistical confidence
guarantee. Bound work below by N and output above
by work minus N. If the checks fail or bounded output is nonpositive,
keep marginal pair costs and the independent group estimate. Exact zero
in the sparse representation remains usable. Keep this policy opt-in.
The host-shared fixture exercises both representations, plan reversals,
NULLs, deletes, cancellation of nearly equal moments and legacy slots.

After the imports, transactionally update a free slot or the previous
lakehouse slot on the key in `pg_statistic`. Private kind 21873 uses
`stanumbers` with a format marker, four 16-bit limbs of a 64-bit binding
hash, D, S and P. Marker 746501 retains this original layout and uses
marginal pair costing. Marker 746502 appends N, comparisons and unequal
pairs as real values. A negative pair count indicates unavailable costs.
A new paired refresh replaces either version. Preserve ordinary slots and
decline a conflicting format.
Use the UUID supplied to the scan even if ALTER SERVER runs concurrently.
Match server OID, expected UUID, table name, snapshot option and both
column numbers, types and names. A fingerprint is advisory and can collide.
Check current key D, statistics eligibility, absence of manual overrides,
direct invoker access and table SELECT. Mark plans as role dependent
before the privilege check so a cached plan follows SET ROLE in either
direction. These statistics cannot grant
access, prove a result or authorize a rewrite.

At the FDW grouping callback, recognize a single pinned foreign input,
one bare grouping key, its sole restriction `k IS NOT NULL` (or no
restriction when core establishes the key is NOT NULL) and a single
`HAVING count(DISTINCT v) > 1` or `>= 2` with a built-in integer or
bigint comparison. Require a direct value column without FILTER or
aggregate ordering. The matcher covers direct SQL and entry 4 output.
Adjust the rows of complete ordinary aggregate paths and their per-row
projection cost before downstream planning. Keep the cost of forming
all groups. PostgreSQL clamps cardinality to at least one. Missing or
mismatched evidence leaves the default estimate in place. The setting
defaults to off and the callback performs no remote reads.

## 6. The cost-model ladder

### 6.1 L0 — deterministic rules (now)
Matcher categories decide; no model. Every current behavior stays in this lane until §3 rule 3 is satisfied.

### 6.2 L1 — parametric cost model
Closed-form cost functions per variant, coefficients fitted by regression on the telemetry dataset: e.g. `cost_pullup ≈ a·M_group + b·N_probe + c·scan`, `cost_subplan ≈ N·(d·M + e)`; choose the cheaper. Inspectable, printable in EXPLAIN, and the reference implementation for L2.

For an Iceberg scan, estimate rows emitted, selected compressed bytes,
origin operations by kind, and local decode and recheck work separately.
Use the remote projection and pinned file and row-group statistics when
available. Model cold and qualified warm reads separately and use a
conservative estimate when the pin or its statistics are unknown. Keep
latency in PostgreSQL planner cost units and report estimated provider
charges separately. Fit latency coefficients from execution telemetry.
Plan from local statistics without making catalog or object requests.

For repeated reads, compare the estimated cost of independent scans with
any proven shared-scan alternative. Include startup, local materialization
and spill, rescans, and expected demand for each branch. A single selective
branch or early LIMIT can favor independent scans. The q9 experiment in
[spec 21](21-cache-performance-plan.md#q9-projection-and-repeated-scans)
demonstrates a candidate for testing. Stock FDW and the managed cut each
need qualification of their own eligibility and snapshot semantics before
the candidate is available to a selector.

For correlated groups compare ordinary probes, one probe per distinct key,
full grouping, and key-restricted grouping after proving the eligible SQL
semantics in the host. Estimate outer rows and distinct non-null keys at the
point where the subquery runs, after applicable filters. Model the overlap
of those keys with admitted files and row groups separately from the size
of the groups or the build-side memory. A small key set can reduce aggregate
state or spill while leaving physical coverage unchanged. A dynamic key set
can eliminate physical work only after the host establishes it is complete
for that evaluation and the reader proves exclusion for a file or row group.

The physical seam groups the already admitted inventory into adjacent
[file tiles](modules/02d-embedded-published-reader.md#file-tiles-for-host-scheduling).
The FDW and managed TableAM use tile boundaries on their admitted base. Embedded hosts can schedule tiles
independently against a shared retained-output budget. Tile file counts and
whole-object bytes can inform scheduling and cost features. Use measured
requests, projected bytes, decode and spill to calibrate costs. File tiling
alone leaves the SQL and pruning decisions unchanged. Apply key restrictions
to the inventory once where proved, then tile the surviving work. Covering
the same files again for each key tile multiplies remote work. The proposed
kernel selector estimates physical scan alternatives from information the host
can supply at planning time. PostgreSQL, ProximaDB or another host compares
complete relational paths, including build startup and materialization, and
assigns admitted workers. At execution the same Rust reader selects files,
row groups and byte ranges under the actual scoped pins, completed build and
resource grant. Its decisions can refine scan work within the host's chosen
path. Training labels must distinguish information available to the planner
from information first observed at build completion or decoder demand.
[Physical tile selection](modules/02d-embedded-published-reader.md#physical-tile-selection)

Cost file-open overlap independently of data-range overlap and host worker
parallelism. The first shared lane overlaps only admitted
[Parquet file metadata](modules/02d-embedded-published-reader.md#bounded-parquet-file-opens).
Estimate waves from surviving files, qualified HEAD and footer latency,
and expected consumption, and charge lookahead that may be discarded on
early stop. The runtime limits memory and concurrent file opens regardless
of the estimate. Compare the same pinned read with serial file opens, using
first-batch latency, time to completion, monotonic request counters and the
reuse and deferral counters. Manifest fan-out follows exact-pin selection
and retains deterministic reconciliation. Decode workers require a separate
resource budget and, for PostgreSQL, the authorized inventory handoff.
The current width comes from session policy. A future cost or telemetry model
can request a smaller eligible width using query shape and estimated demand.
The execution-time instance budget covers both foreign and managed base scans,
including callers using the same login. Train on requested width, grant, waits,
work started and work reused so contention is distinguishable from a poor choice.
The managed selector must finish its cut proof before scheduling its files. See
[setting scope and capacity across connections](modules/02d-embedded-published-reader.md#setting-scope-and-capacity-across-connections).

The q35 canary compares the two available plans in one read-only backend at
identical table pins. It verifies eligible plan shapes before timing and
compares every result against an independently supplied row count and
multiset digest. The order alternates. A separate analyzed plan records
actual loops without adding its execution to the timed samples. In both
plans the inner AVG must consume an inner join of the pinned `catalog_sales`
and `date_dim` scans on the shipped sold-date equality. InitPlan and SubPlan
branches cannot supply either side of that join. The grouped aggregate must
feed the main plan. Qualification accepts it with or without the planner's
wrapper alias. It retains plans that fail this check for diagnosis.
The receipt captures effective planner and reader settings, local table
estimates and visible join/filter column statistics, source and package
identifiers, and logical storage operation counts when the package exposes
them. On builds with file-open admission it records both
`lakehouse.file_open_concurrency` and `lakehouse.file_open_server_limit`. A timeout, result mismatch or unexpected plan disqualifies the pair.
A passing canary verifies this q35 pair at the recorded settings. The
full-sweep and cross-profile gates govern the first fitted L1 selector.
[Reproduce the paired canary](../../scripts/perf/README.md#compare-the-two-q35-plans)

### 6.3 L2 — ONNX-compiled variant selector in the hot path
The decision runs in the shared PostgreSQL adapter after it validates an aggregate candidate and before it mutates the query for `standard_planner`. The fork and stock paths call the same decision once per planning invocation, including replanning. **Hot-path contract (binding for every layer built on this spec)**: capture is lock-free in-memory only (no locks, no I/O, no table access at capture time); the flush runs off the execution path at commit (a background-drain lane via the publisher-worker pattern is the v2 upgrade that removes even that); the ONLY hot-path logic is the compiled-model decision, and its throughput is a measured, budgeted property — cheap enough to be non-prohibitive, structured enough to stay learnable.

**Capacity ladder** — model capacity is a measured dial, not a guess. Each level ships only with (a) a measured p99 decision latency via the embedded evaluator on EVERY active profile per §6.4 rule 3 and (b) an accuracy receipt (wrong-variant rate on the labeled sweep vs L1). Bigger weights must BUY accuracy: a level with no wrong-variant improvement over the incumbent is rejected regardless of latency.

| Level | Features k | Ensemble | Relative weights (trees × depth, summed over ensemble members; anchored to the B0 TREE variant) | p99 budget | Ships when |
|---|---|---|---|---|---|
| B0 | 16 | linear classifier or 1 shallow tree | 1× | ≤ 25 µs | L1 residuals justify L2 |
| B1 | 32 (2×) | GBT, 2× depth, 2× trees | ~4× | ≤ 50 µs | beats B0 on the sweep |
| B2 | 32 | GBT, 4× depth, 4× trees, 3-model ensemble | ~16× | ≤ 100 µs | beats B1 materially (≥ 1/3 of remaining wrong-variants) |
| B3 | 64 (per-statement histograms of historical fingerprint timings) | largest ensemble the evaluator holds | ~64× | ≤ 250 µs | opt-in `lakehouse.decision_profile = xl` for measurement, never default |

- **Model classes**: tree ensembles / linear classifiers only — the preferred runtime is the embedded evaluator for the restricted ONNX subset (TreeEnsemble/LinearClassifier ops); a full `ort` C API build with a statically linked onnxruntime core is the fallback ONLY if a future model needs ops outside the subset. **All features pre-planning-available at the hook's insertion point** (the raw parse tree, before any planning): parse-tree-derived properties (sublink/aggregate/operator classes from the matcher's shape walk), §4b table_stats cardinalities, filterability-tier histograms, param-class counts, manifest/file counts, **historical per-fingerprint storage-op counter aggregates from query_stats/query_stats_scans (§4a) — with a zero-history sentinel for first-sighting fingerprints — historical fingerprint timings from query_stats**. Planner row estimates do NOT exist at this point and are not features (family E's complaint about weak pre-planning cardinality is acknowledged — the model compensates with table_stats + selectivity defaults). Matcher DECLINE paths are never features; the doctrine "the model never enables a declined rewrite" is unaffected.
- **Capacity receipts are re-run on every model swap**: a content-hashed artifact ships with its ladder row (level, measured p99, sweep accuracy); the telemetry dataset records which hash decided each run. A new model must beat the incumbent on the pinned sweep at its level's budget before rollout — capacity never ships on faith.
- **Hot-path discipline**: model bytes AND the feature sources are cached per backend — the model artifact plus a lazily-loaded feature snapshot (§4b stats + historical aggregates, read once at the first decision, refreshed off-path via the same background-drain lane as §4a) — so the decision itself reads only memory (heap reads at plan time cannot meet B0's budget); inference is one `Run` call or a tree-walk over a pre-flattened array; allocation-free after warmup; a model load failure or version mismatch falls back to L1 permanently for that backend (one WARNING, no per-query cost). **Runtime output faults are inputs to the same fallback**: a non-finite (NaN/Inf) score, a class index outside the registry-entry range, or an argmax tie (broken deterministically by lowest index) sends THAT statement to L1 and increments a telemetry counter — a TreeEnsemble fed an unexpected input can emit exactly this garbage. Each ladder level's p99 budget is a hard ceiling measured in §7; a level that misses its ceiling ships at the next lower level. **The default-path ceiling is B2's ≤100 µs p99** (B0's 25 µs and B1's 50 µs are the earlier rungs; B3 is opt-in xl and never default) — this supersedes the single-model 50 µs figure of earlier revisions.
- **Versioning**: the model artifact carries a content hash; the telemetry dataset records which hash decided each run, closing the retraining loop. Model swaps are data-only changes (no recompile), gated by the same receipt discipline: a new model must beat the incumbent on the pinned sweep before rollout.
- **Fail-safe doctrine**: L2 may only select among registry entries the matcher has already proven equivalent for the statement at hand. Decline paths, volatile guards, and the foreign-CTE gate are not model inputs — they remain deterministic code. Semantics never depend on model output.

### 6.4 Measurement matrix (multi-hardware, multi-scale)

Ladder receipts and QPS baselines are only correct when accumulated ACROSS
hardware profiles and scale factors on pinned engine versions and identical
dataset snapshots. A q35 pair JSON is query-level input to that evidence.
For profile qualification, pair it by SHA-256 with a host record containing
the observed server hardware, resource limits, deployment, package and data
identities required below. A remote pgwire client supplies a profile label
and cannot independently observe server hardware. A passing pair alone
qualifies its result and plans. The fitting dataset requires the profile
record and the full workload gates.

**Host profiles** (extend as hardware joins; profile ids are stable):

| id | host | CPU | RAM | storage | character |
|---|---|---|---|---|---|
| wsl2-dev | WSL2 workstation (current dev box) | 16c AMD Ryzen 9 7950X | 125.8Gi | compute only on the LAN rig: its catalog and object store are on dataserver3, over the network, on that host's rotational storage; its own disks are WSL2 virtual disks | CPU-bound at scale with local storage; storage-latency-bound on the rig, where every request pays the LAN and dataserver3's disks |
| dataserver3 | singh.local server | 32c Xeon E5-2630L v3 @1.8GHz | 30Gi | 4x419G rotational RAID | many-cores, storage-latency-bound — the honest profile for object-store-heavy workloads |

The `wsl2-dev` row's CPU and RAM columns were rewritten on 2026-12-10 from
the [host record](modules/fixtures/q35-reuse-defaults-host.json) of the
first receipts that carry the id, and its storage and character columns
now say where the LAN rig keeps its storage. Until then the row read
"laptop-class, few cores", "16-32Gi" and "NVMe-class", with the character
"fast-storage, CPU-bound at scale", as written on 2026-11-24; no receipt
had used the id. A receipt names the profile of the host PostgreSQL runs
on; the host record names the catalog and the object store. A different
WSL2 host joins as its own row.

What dataserver3 keeps was observed there on 2026-12-10, for the first run
on that host ([host record](modules/fixtures/q35-reuse-defaults-dataserver3-host.json)):
eleven 419.2G rotational devices, ten of them in a 2T RAID10, and the
object store's data on the system volume, a rotational logical volume, not
on the RAID. The `wsl2-dev` row's storage text was corrected on the same
observation; the `dataserver3` row's storage column is the owner's to update.

**Scale factors**: TPC-H/TPC-DS SF=1 and SF=10 minimum on every profile; SF=100
on dataserver3 when disk headroom allows (SF1 exists to debug shapes, SF10 to
compare, SF100+ to trust).

**Comparability rules**:

1. Every profile qualification receipt records the profile ID, CPU model,
   core count, RAM, storage class (ROTA flag), kernel, engine commit, build
   type and exact dataset snapshot IDs. The paired q35 driver requires
   `--profile-id` and records the package, source and data pins. The host
   record supplies the server-side observations and the pair receipt digest.
2. Cross-profile comparison is only valid for the SAME snapshot ids and engine
   commit; the pinned-receipt machinery (RULES §10 + [10-testing](10-testing.md)
   "Milestone TDD and smoke receipts") enforces the dataset/engine pins.
3. Ladder levels (§6.3) must meet their p99 budget on the SLOWEST profile in
   the active matrix — shipping on the fast box alone is not compliance.
   Per-profile budget notes ride in the receipt (a B2 decision at 80µs on
   NVMe and 180µs on dataserver3 is one receipt, not two).
4. The physical collector and the labeled sweep (§4c item 4) run on EVERY
   profile: family signatures (storage-bound vs CPU-bound) are expected to
   differ across profiles, and that difference is itself training data for
   the cost model — the model learns per-profile behavior from per-profile
   telemetry (profile id enters as an ordinal slot in the fixed 1×k tensor —
   trees split on the index; a newly joined profile invalidates the incumbent
   model and forces a retrain/re-receipt; the §6.3 k-budget accommodates the
   slot by replacing a scalar feature slot at B1+).
5. CI (GitHub runners) measures neither ladder latency nor QPS — CI pins
   correctness only. Performance receipts come exclusively from the named
   profiles, cold-cache protocol documented per run.

**The q35 planner pair, taken 2026-12-11.** `lakehouse.agg_pullup` off
against on, on the shipped q35 over three bound tables at exact snapshots, in
one backend with five samples per arm, on both host profiles and at both
scales, at one commit (`bb950b63672`) and one set of snapshot ids:
[host record](modules/fixtures/q35-pullup-host.json), which links all five
receipts by SHA-256, the failed attempt kept below included. At that
commit the rewrite changed no counted origin operation: in every pair the
origin ledgers of the two arms were the same in every class. The
2026-12-17 rerun at `8d530762522` differs in range GETs
([§2 Evidence](#evidence)). What it removes is the subplan's
re-execution: with it off the analyzed plans run the correlated subplan 123
times at SF10 and 17 at SF1, each time scanning `catalog_sales` again; with
it on every scan runs once.

| Scale | Host profile | HEADs per attempt (same in both arms) | Range / whole / stream GETs per attempt (same in both arms) | Median off, s (min–max) | Median on, s (min–max) |
|---|---|---:|---:|---:|---:|
| SF10 | wsl2-dev | 0 | 2,016 / 22 / 5 | 570.75 (528.31–580.26) | 35.73 (33.21–38.34) |
| SF1 | wsl2-dev | 0 | 248 / 10 / 5 | 10.60 (10.33–11.13) | 4.21 (3.99–5.07) |
| SF10 | dataserver3 | 0 | 2,016 / 22 / 5 | 1,418.71 (1,405.28–1,441.13) | 72.12 (70.73–72.51) |
| SF1 | dataserver3 | 0 | 248 / 10 / 5 | 25.30 (24.75–26.65) | 7.85 (7.67–7.97) |

Local runtime (RULES §10): the server's own ledgers per attempt and medians of
five after a warmup; not a provider claim. The two hosts differ in more than
hardware, since on `wsl2-dev` the store is reached over the LAN. The first
SF10 attempt on `wsl2-dev` failed when a data-file GET could not reach the
store for about a minute; its receipt is kept, and the record says what
happened.

### 6.5 L1 seam — planner-visible foreign-table cardinality (landed 2026-11-26)

**Proposed validation for date joins.** A selective calendar filter may
cover a large fraction of the fact table's active dates. Treat whole-year
and year-plus-month predicates separately. In offline evaluation,
compare the global join estimate against the mass of matching keys in
a fact-key histogram. Account for dimension multiplicity or decline if
uniqueness is unknown. Match snapshot, field IDs, schema, visibility and
delete coverage. Separate partial worker estimates from global rows.
Exclude early stops, rescans and incomplete measurements from training,
and report timeouts separately.

Hold out query families, snapshots and scales. Report median and tail
Q-error, zero-row cases, CPU per completion and mixed-load latency and
throughput. Keep PostgreSQL estimates on stale or sparse evidence. This
experiment changes no paths, rewrite eligibility or pruning decisions.
Any planner integration requires validation before costing paths and
must add no synchronous origin reads.

The [SF10 date control][sf10-date-check] reproduced all 84 serial
join estimates using the filtered date count from the plan and the
full calendar size. An offline histogram reduced median Q-error for
1998 but estimated zero for every catalog sales month. Verify that
statistics cover the requested dates before considering this method.
Keep sample gaps separate from evidence of an empty join.

[sf10-date-check]: modules/fixtures/sf10-gap/date-coverage.md

**Opt-in join count experiment.** The
[complete count control](08-maintenance.md#43-join-counts)
uses the [integer estimator](modules/08f-shadow-estimates.md) with live
rows from full projected scans. The refresh checks a pinned UUID and
snapshot, resolves projected names to positive field IDs and streams
through deletes to EOF. The relation locks and catalog invalidations
bound reuse of the attribute mappings. No raw counts enter shared
statistics through this control.

At refresh start record the relation's RELOID syscache hash. During
collection count all watched invalidations. After a successful refresh
use a separate counter shared by the completed sides. Increment it for
all watched events except a nonzero RELOID hash differing from every
retained relation hash. Zero may denote a reset. A collision can cost
an estimate but cannot establish a match for sizing.

By default the two summaries belong to the top transaction. With
`lakehouse.join_count_session` enabled at collection and commit, a
backend may retain one complete pair from that transaction. Both
collections must run as the authenticated superuser. Keep only copied
summary data and binding information. Starting an eligible refresh or
accepting a scan summary evicts both retained sides. Never complete a
pair across transactions.
A top-level abort, two-phase prepare or resetting retention drops
the retained pair.

Recheck the recorded table snapshot and expected server UUID from
local catalogs under the next query's relation locks. Require the
same effective role, unchanged invalidation generation and ordinary
eligibility checks. Never open a scan for this lookup. Locks from
refresh need not cross the commit. The [session test][counts-session]
measures the remaining cost against both repeated refresh and native
sizing. There is no cross-backend sharing.

[counts-session]: modules/fixtures/sf10-gap/join-session.md

With `lakehouse.join_count_capture` explicitly on, allow one tentative
summary per backend in executor storage. As for refresh, accept
explicit and implicit transaction blocks. Check the caller, mapping,
UUID, snapshot and physical field IDs. Require a single range table
entry, no scan quals or pushed predicate and integer batch columns.
Count live indices after deletes. Fence option lookup through
scan end against watched invalidations. Require serial EOF, all tasks
opened, no row groups pruned and no rescans. Apply the same size limits
as refresh. Only then transfer the summary to transaction storage.
Do not add planner reads or require a second scan. See the
[SF10 comparison](modules/fixtures/sf10-gap/join-capture.md).

For a supported top-level join, `joinrel_setup_hook` replaces only the
join relation row estimate before path enumeration. Sum the fact
frequency of each selected non-NULL dimension key with multiplicity.
PostgreSQL rounds the result and floors an empty join at one row.
Normal costing and executor checks remain in force. The estimate
provides no proof for pruning or query rewrites.

Allow the planner's grouping entry in addition to the existing range
table limit for ordinary GROUP BY. Require a group clause and no
remaining grouping sets for that entry. Keep the two base relations,
restriction checks and exact join conditions unchanged. Only estimate
the join below grouping. A pushed-down HAVING clause must pass the
same checks as other restrictions. The [five-query study][reuse-counts]
found fewer temporary writes but higher backend CPU on two workloads.

The [aggregation profile][join-profile] separated collection from
five queries using retained counts. The CPU gap persisted after
collection. Holding exact estimates fixed, sorted aggregation used
less backend CPU in all three rounds but took longer in all three.
The profile does not explain the extra time. No fact row groups were
pruned. Check the work above the join and sensitivity to LIMIT before
changing costs or defaults.

[join-profile]: modules/fixtures/sf10-gap/join-profile.md
[reuse-counts]: modules/fixtures/sf10-gap/join-reuse.md

Record the sizing role in private planner state. At planner shutdown,
after chaining any prior shutdown hook, mark the plan role dependent
for cache reuse. Only if both the planner and statement still lack a
role dependency, also record that role OID in the statement extension
state. This marker survives a cached plan copy. The executor requires
the same superuser and all ordinary runtime checks to admit this case.
Decline sizing if a later plugin has replaced the shutdown hook.

The [SF10 join count check](modules/fixtures/sf10-gap/join-counts.md)
compares both switches on the same snapshots as the date control.
The [return joins](modules/fixtures/sf10-gap/join-holdout.md) extend
the check to other facts, years and household filters. All plans still
used hash joins. In two-session trials, concurrent refreshes of the
same inputs queued. Keep the default off pending evidence that better
plans repay refresh and planning overhead under sustained load.

The [fixture](../../src/test/lakehouse/fixtures/fdw-distinct-check.py)
uses seven fact keys and a much larger dimension. Its selected keys
give 388,574 pairs after deletes. It checks both join orientations,
missing keys, unsupported predicates, parameterized filters, changed
bindings, transaction boundaries and overflow. This exercises one
edge. Keep the experiment off by default pending held-out comparisons,
refresh and planning costs, and mixed-load qualification. The SF10
date control above did not test the planner hook.

The q4 profile (2026-11-26, both hardware profiles) exposed family E at its
root: every un-ANALYZEd foreign table planned as core's rows=1000 default
(costsize.c set_foreign_size_estimates), so the six-way `year_total` CTE
self-join planned as Nested Loop chains over multi-million-row inputs. The
relsize slice grounds the cost model in Iceberg metadata:

- `lakehouse.plan_rows_mode = default` uses PostgreSQL catalog estimates.
  Under `lakehouse.stats_source = recorded`, ordinary planning
  and plain FDW EXPLAIN perform no origin I/O; under `dynamic`, the default
  ([module 06d](modules/06d-planner-statistics-sources.md)), a plan makes
  one load-table request per table, except for a foreign count the count
  path serves (module 06d, 2026-12-18), and at most one configuration request
  per plan, none while the backend keeps the catalog's configuration
  (2026-12-17; before, two requests per table), and none for a table whose answer the backend kept, within `lakehouse.catalog_table_ttl_sec` and with no commit of this instance since, for a plain `SELECT` (2026-12-22, spec 23 §4). For an
  isolated profile, a superuser can opt into `metadata` for an unbound
  base foreign relation checked as the same role. This resolves the
  requested snapshot and sums checked manifest row counts per plan. A
  missing mapping, unavailable provider or invalid count leaves the
  local estimate. Cancellation and other PostgreSQL errors propagate.
  Use ANALYZE to persist serving estimates in the PostgreSQL catalog.
- `lakehouse.plan_rows_scale` (PGC_SUSET, default 1.0): per-profile
  multiplier on metadata rows — the operator-facing L1 calibration knob.
  Use labeled sweeps with `--profile-id` and verified full-table reference
  counts for calibration. Pruned executor samples cannot supply this
  reference. A date join error alone cannot justify scaling a base table.
  The model influences planning inputs ONLY; rewrite admission stays with
  the L0 matcher (§6.1 doctrine unchanged).
- [Explicit distinct refresh](08-maintenance.md#41-refresh-clustered-integer-keys)
  supplements the sample for selected pinned foreign integer keys. One
  scan session projects all requested keys. Use the native reader's live
  indices and discard NULLs. Keep the smallest 16,384 distinct ranks
  from a fixed 64-bit permutation per column. Truncating a union produces
  the same retained set as merging truncated sets, including overlapping
  domains. A max heap and a membership table bound memory independently
  of row and file counts. Above capacity, divide 16,383 by the normalized
  largest retained rank, rounded to the nearest count and bounded by
  16,385 and the number of non-NULL rows. No general accuracy guarantee
  applies. Publish fixed counts in one transaction via PostgreSQL's
  attribute statistics interface only after the entire pin succeeds.
  These estimates inform costs only. They never prove uniqueness or
  equivalence. The optional paired estimate above adds a local planner
  lookup for eligible shapes. Execution remains unchanged.
- ANALYZE tier: the FDW provides AnalyzeForeignTable and AcquireSampleRows:
  metadata relsize followed by one reservoir over the live rows of
  selected files. Sample without replacement using PostgreSQL's Vitter
  skip counts, carrying the remaining skip across batches and files.
  Restore stream order before computing correlation. A surviving row
  after a run of deletes has the same chance of selection as any other
  surviving row. A sample covering the entire surviving population
  contains each row exactly once.
  Within `lakehouse.analyze_budget_mb` (default 64 MiB), include all
  nonempty files. One position per row stratum can make a clustered
  key look unique when the stratum width matches the run length.
  A simple random sample allows nearby duplicates to occur together.
  Beyond budget, divide the file bytes in manifest order into as many
  strata as the budget's share of the file count, rounded down with a
  minimum of one. Choose a byte independently in each stratum and read
  each selected file once. This removes the common stride that could
  alias a periodic file layout. Whole files can exceed the target.
  Conditional on selection, the sample represents the live rows of
  those files only. Key ranges confined to omitted files can remain
  invisible. See the [maintenance guide](08-maintenance.md#4-statistics-analyze).
  A scan that read every file with rows to EOF reports the exact
  surviving count. Otherwise retain the manifest record count, since
  extrapolating deletes from a few files can amplify skew.
  Task I/O errors abort explicit ANALYZE. ANALYZE populates per-column
  NDV/MCV/histograms into pg_statistic. Fixtures: 5000 rows / 7 distinct
  grp values plans the qual at ~1/7 (~713 rows vs the local fallback of
  1,000 rows before ANALYZE); a 15-file/150k-row table exercises the
  reservoir across tasks (`analyze-check.py`); twelve files of one
  day each record twelve distinct days within the budget and an
  alternating column at half and half, and under a budget of 40% of the
  table's bytes fewer days drawn from both ends of the table, exercising
  the file budget (`fdw-analyze-spread-check.py`); a
  1,500-row pinned table sampled at 300 positions, one row in five, records
  its 1,499 surviving rows, and a 100-row table sampled whole keeps every
  position on its own row, 100 distinct values recorded
  (`fdw-analyze-visible-check.py`). Stats tiering per profile:
  metadata bounds compose NDV for integer-like columns (§4b
  filterability tiers) as the zero-IO approximation; explicit ANALYZE
  samples for approximate statistics — the composed tier is the dynamic
  statistics source (the §4b export, read while planning by
  [module 06d](modules/06d-planner-statistics-sources.md)), selected by
  `lakehouse.stats_source`, whose default is `dynamic` since the
  per-backend memo landed. `dynamic` is a `USERSET` source by decision
  ([module 06d](modules/06d-planner-statistics-sources.md)): it plans with
  the calling user's own server options and user mapping, so no privilege
  is crossed. The operator-only `plan_rows_mode = metadata` applies only
  to a superuser's plan of an unanalyzed table, and only when dynamic
  statistics are inactive: under `recorded`, or for a
  statement planned before the planner hook was loaded. The planner skips
  it whenever dynamic statistics apply (2026-12-17, corrected from
  "remains the calibrated sizing knob"). Under `dynamic` planning makes two catalog
  requests per table per plan, and reads metadata and the manifests once
  per catalog pointer per backend ([module 06d](modules/06d-planner-statistics-sources.md)).
- Local physical-cost tier (#111): complete samples publish the observed
  live cardinality. The page-equivalent estimate for an explicitly pinned,
  unscoped attachment includes independently rounded manifest data-file
  sizes, with the previous record-based estimate as a floor. The
  [reader module](modules/02-iceberg-reader.md#foreign-table-statistics-from-live-rows)
  defines the fallbacks. Use the local estimate as an input to PostgreSQL
  path comparison. Qualify join selection with held-out pinned workloads
  before calibrating for projected reads, requests, or cache state.
- Normal execution and explicit ANALYZE surface origin failures. Plain
  EXPLAIN skips scan initialization. Remote estimate mode can still contact
  the origin while building a plan and may load delete data through the
  existing scan constructor. Use it in an isolated profiling session.
- **CTE discriminator and group-key statistics synthesis (`cte_stats_hook.c`,
  extended 2026-12-11):** Core's `examine_simple_variable` (`selfuncs.c:6099`)
  punts on flattened `UNION ALL` CTEs (`rte->inh == true`) and falls back to
  `DEFAULT_NUM_DISTINCT = 200`, which explodes multi-way CTE self-joins
  (`q4` estimated `1.32e23` rows and timed out at >900 s under `LIMIT 100`
  Nested Loops even after `cte_pivot` folded discriminator quals; `q11`
  estimated `4.22e15` rows). `lakehouse.cte_stats_hook` (planning input only,
  §6.1 doctrine) collects both discriminator equality literals (`>= 2`
  distinct literals) and CTE self-join keys (`Var(ref1, a) = Var(ref2, a)`)
  before `lakehouse_cte_pivot_apply` runs, chains to `prev_stats_hook` on decline, and
  unwinds its stack frame in `PG_FINALLY` on planning errors. When no
  literal entry matches a CTE column, it inspects the CTE's `subroot` (and
  all appendrel children of a flattened `UNION ALL` of grouped subqueries):
  - *Tier 1 (known base-column NDV):* resolves the underlying base column
    past `rte->inh` (declining RLS-bearing `securityQuals` and ungranted
    `!acl_ok` columns) and takes the maximum known `stadistinct` across
    branches (clamped to CTE tuples), recovering the base column's
    `pg_statistic` or dynamic integer/date NDV when branches share a common
    key domain (the `q4`/`q11`/`q74` shape) without inflating low-cardinality
    group keys.
  - *Tier 2 (un-analyzed join-key fallback):* when every branch's base column
    has unknown `stadistinct` (e.g., an un-analyzed `text` join key such as
    `customer.c_customer_id` under `dynamic` stats on `sf10_fresh`) and the
    column is a recorded CTE self-join key, synthesizes
    `cte_tuples / nbranches`, capped by `max_base_tuples` whenever any branch
    resolves a base relation (`max_base_tuples > 0`). Non-join columns decline
    Tier 2. Pinned in `cte-stats-check.py`.

Canonical data law (2026-11-26): ONE Iceberg dataset copy lives in the
dataserver3 Garage bucket `warehouse`; compute servers target it over the
network (WSL2 profile = remote-S3 latency class, ds3 profile = local class).
Garage keys are imported (GK-format IDs, 64-hex secrets) so both stores
accept identical credentials; the compose fixture stack (CI-fast tier)
remains SeaweedFS until the compose-swap slice lands.


## 7. Exit criteria per layer

| Layer | Exit receipt |
|---|---|
| Telemetry | `--telemetry` run over the full labeled sweep produces a complete dataset; per-SubPlan counters reproduce the q1 signature (mechanics note: this needs one throwaway scratch build of the instrumentation against a pre-#104 tree — a RULES-compliant local measurement, never a cherry-pick onto a living branch) |
| Taxonomy | every timed query carries a family label; composite queries recorded; unknown-signature queries explicitly listed |
| Registry | entry 2 (hashed subplan) merged with its equivalence table, red→green fixture and receipts for verified family-B shapes |
| L1 | fitted coefficients published in the spec; leave-one-query-out validation on the sweep; wrong-variant rate < 10% |
| L2 | ladder receipts published (every level: measured p99 within its budget per §6.4 rules 1 and 3 + wrong-variant rate vs incumbent); model-vs-L1 agreement report; fault-injection fixture covers load failure AND runtime garbage (NaN/Inf, out-of-range class, argmax tie) each falling back to L1; **an equivalence-under-either-choice fixture runs the same statement under the selected and the non-selected proven-equivalent variant and asserts identical rows** (the north-star claim, tested) |

## 8. Non-goals

- ML never gates a rewrite: matcher output is not a feature, and no learned component can enable a rewrite the deterministic gate declined.
- No official TPC certification track; the DuckDB-over-same-S3 envelope run remains the external sanity bound (exploratory, documented).
- No model training inside the server: training is offline tooling; the server only runs exported artifacts.
- No per-query online learning: the loop is batch retrain from telemetry, receipt-gated.

## Superseded

2027-01-01 · Any managed input kept an entry 4 candidate in shadow: the
matcher compared costs for pinned inputs under `lakehouse.reader_shadow` and
rewrote nothing, also under `force`. The owner decided that both kinds of
table share one path, so managed tables are [served](#managed-membership) and
that observation is gone.

2026-12-31 · Entry 4 required a positive snapshot pin on every foreign
input. This excluded ordinary catalog-current tables even when the
producer can obtain both values from a single authorized scan. For
that case the owner reopened admission. Keep the pin requirement for
bound servers and paired evidence. The earlier
catalog-current EXPLAIN comparison records the old behavior.

2026-12-27. The [shadow assessment](#shadow-aggregation-decision) proposed
follow-up measurements of statement lifetimes, cache states and resource
use. Those proposals are frozen because the diagnostic did not change
the grouping decision. Only
[08d gate 1](modules/08d-join-cardinality.md#implementation-gates)
remains active for offline cardinality work.

2026-12-22 · §6.5 said that under `dynamic` a plan makes one load-table
request per table. A backend now keeps a table's answer within
`lakehouse.catalog_table_ttl_sec` (default 300 s), ended by any commit of this
instance: within that age a plan makes none for that table (spec 23 §4).

2026-12-22 · §6.5 collected counts only through explicit refresh.
A full serial scan can supply the same live keys without repeating
the read. Sampling and partial scans cannot prove completeness.

2026-12-21 · §6.5 limited counts to one transaction. Repeating the
same collection incurs full scans and conflicting locks. Explicit
retention of a committed pair now allows fresh plans on the same
connection to reuse it after local catalog checks.

2026-12-21 · §6.5 excluded RTE_GROUP. The grouped return queries
showed that this lost eligible two-table estimates. Account for
ordinary grouping separately from the join inputs.

2026-12-21 · §6.5 used one invalidation counter across collection
and reuse. An unrelated table rename discarded a completed pair.
Keep the broad collection check and narrow RELOID handling on reuse.

2026-12-21 · §6.5 required pruning off to avoid losing runtime bounds
on role-dependent plans. Recording the source of the role dependency
lets an otherwise eligible plan keep both controls.

2026-12-21 · §6.5 previously confined the date check to offline
analysis. The failed catalog sample and the complete count replay
justify a separate opt-in path for full, pinned evidence. Sample
statistics still have no such override.

2026-12-17 · The stock PG19 package shipped `lakehouse.agg_pullup` off
(opt-in since #141). It is now on by default, as in the fork, because
the missing decorrelated plan is PostgreSQL's and applies equally to
stock (§2, "Why object storage needs the rewrite"). §6.5 also said
`plan_rows_mode = metadata` "remains the calibrated sizing knob" under
the `dynamic` source. The planner skips it whenever dynamic statistics
apply, so it applies only under `recorded` or for a statement planned
before the planner hook was loaded. Family B (taxonomy row B) named keyed
memoization as its remedy. A materialized
parameter-independent inner is now evaluated first, under the
preconditions in §2 "Family B".

2026-12-16 · §5 entry 4 previously charged sorting without pricing hash
build, probe or batch I/O. In a two-row-per-key test at 64 KiB the
dispatcher preferred a slower join and assigned it the same cost when
the hash table fit as when it spilled. Include PostgreSQL's initial
hash-join estimate for measured inputs, keeping the separate match,
scan and spool charges.

2026-12-16 · §5 entry 4 charged tuple CPU only for surviving pairs.
In an SF100 order-key projection, 904,010,989 same-key matches reached
the inequality and none passed. The resulting cost comparison favored
a slower join. Charge tuple CPU before filtering when measured match
counts are available. Output still determines spool and reader work.

2026-12-16 · §5 entry 4 previously declined all nearly cancelling
moments and ignored the cost of the second foreign scan. Constant
values within each key can look highly variable across keys. Sampling
within keys recovers the small output, but ignoring the extra scan
then favored a slower self-join in both host fixtures. Charge that
scan when a paired refresh supplies the live population and costs.

2026-12-16 · §5 entry 4 initially used marginal statistics for all
self-join pair costs. Equal marginals and identical group survival can
hide different pair multiplicities. Prefer measured costs when available
and keep the former calculation for missing or unreliable measurements.

2026-12-15 · §6.5 used one position per row stratum, advancing deleted
positions to the next survivor. When keys repeat in runs as wide as
the strata, every sampled key can appear unique. Deleted runs could
collapse multiple positions onto a single sample. Use uniform reservoir
sampling over live rows instead. Independent byte offsets replace the
common offset across file strata to avoid locking onto periodic files.

In §5 entry 4 the dynamic cost path formerly declined when a scoped pin
had no statistics head. That absence is deliberate. Recorded estimates
now inform the cost comparison on that path, subject to the same
admission and privilege checks. No planner requests are added.

On 2026-12-15, §4b replaces the proposed first-scan-per-snapshot policy
with explicit per-executor sampling. Planned files can vary by predicate
on the same snapshot. Treating the first scan as a census biases estimates.
The 2026-12-13 query telemetry default of on and the original automatic
scan collector are superseded. Both now default off so ordinary reads
avoid optional heap and index writes, WAL and retention work. Existing
explicit overrides still apply. Read-only transactions skip both collectors. §5 extends entry 3 beyond the original root-only scope to
bare count chains because otherwise a wrapper loses a valid child pivot.

On 2026-12-13, entry 3 supersedes the restriction to “int4 column membership
in a literal int4 list”. The bigint year in the shipped query78 widens
integer constants before planning. The new rule checks the entire list
without running any user code. [Regression and parity receipts](modules/fixtures/cte-integer-membership-20261213.md).

The 2026-11-26 cardinality experiment made remote estimates the default
and retained them by relation OID for the backend lifetime. The
2026-11-27 audit restored the local serving default, restricted remote
estimates to operators and removed the relation-only cache. Rebaseline
written performance receipts with the effective estimates and cache
scope recorded.

On 2026-12-03, #141 and the paired q35 canary changed the dependency on
registry entry 2 for L1. Entry 1 already has two comparable variants (the
ordinary correlated plan and the grouped rewrite), so entry 2 is required
only to rank family-B alternatives. The labeled-sweep and cross-profile
gates still apply to a fitted selector.

On 2026-12-12 the PG19 package test superseded the fork-only description
of the GROUP BY and output-width rules. Unmodified PG19 exposes the same
group RTE and width descriptors needed by entry 3. Stock admission remains
opt-in and restricted to queries using the FDW.
