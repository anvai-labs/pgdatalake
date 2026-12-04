# Reader performance review and replay handoff

The rebuild checkpoint is `f3c874a965e` (#164). This handoff preserves the
December 3–4 SF1 LAN observations, reconciles the original nine claims, and
answers the [PR #139
follow-up](https://github.com/anvai-labs/pgdatalake/pull/139#issuecomment-7395044278).
The PostgreSQL planner owns SQL rewrites. The shared Rust reader owns authorized
file reads, window selection, and storage cancellation. Use the [planner
registry](../19-query-shape-taxonomy-and-cost-model.md#5-remedy-registry-l1),
[range delivery contract](../modules/02c-parquet-range-delivery.md), and [progress
tracker](../PROGRESS.md#reader-and-planner-performance) for current implementation
boundaries.

## Historical evidence and its limits

The original LAN sweep used one client worker and one timing per query with a
900-second cap. The 33-query cohort was q1–q35 excluding q14 and q15. The
standalone DuckDB and stock PG19 with pg_duckdb arms read Parquet globs. The
Lakehouse arm read through the Iceberg catalog. The archive retains legacy
digests, based on ordered Python `repr(rows)`, and logical Lakehouse
storage-operation counters. Use the [sweep
CSV](../modules/fixtures/tpcds-hotspots/sweeps.csv) for the individual rows and
the [r3/r4 LAN receipt](../modules/fixtures/tpcds-join-cardinality/lan-sweep.json)
for the subsequent runs.

| Historical cohort | Common completions | DuckDB | PG19 + pg_duckdb | Lakehouse |
|---|---:|---:|---:|---:|
| Original LAN AUTO | 32 | 11.21 s | 16.13 s | 1,074.18 s |
| LAN AUTO rerun, q18 error and q35 timeout | 31 | 10.83 s | 15.65 s | 1,017.23 s |

Across the original 32 completed queries the median **per-query** ratios were
1.36× for pg_duckdb / DuckDB and 69.64× for Lakehouse / pg_duckdb. The sum of
elapsed time had a 66.59× ratio for Lakehouse / pg_duckdb. The original 33
standalone and pg_duckdb digests matched. Lakehouse matched pg_duckdb on 16 of
their 32 common completions, and the successful r3 q35 separately matched both.
Ordering and type differences are candidates for explaining a mismatch. Only a
typed independent result at equivalent inputs can resolve it. Equal row counts,
plans, or request counters cannot establish equality. q22 demonstrated why this
matters. [Native result
audit](../modules/08c-tpcds-hotspots.md#returned-values-and-performance-qualification)

For the 32 matched LAN `off`/`auto` queries, AUTO reduced logical range operations
from 60,968 to 29,749 (51.2%) with identical legacy digests. The median per-query
change was −53.5% for ranges and −5.3% for wall time, with one run per setting.
The separate storage-local comparison has three repetitions per main arm. The
control that read all of `catalog_sales` through DuckDB in 1.3 s (~85 MB/s) shows
capacity for that transfer pattern. The Lakehouse result still needs separate
controls for signing, concurrency, plan consumption, decoding, and deployment
overhead. [Storage-local growth
receipts](../modules/fixtures/ds3-growth-arms-receipts.json) · [Matched signed
DuckDB
comparison](../21-cache-performance-plan.md#q35-wire-and-operator-comparison-with-duckdb)

The historical serial LAN rerun took 63.34 s for q4 and 72.30 s for q28.
The three-worker storage-local runs took about 477 s and 628 s. Host and
worker width both varied. A contention experiment should hold the host,
build, pin and layout fixed while varying concurrent clients.

### q35 attribution and follow-up

| Control | Range reads | HEADs | Range bytes | Elapsed |
|---|---:|---:|---:|---:|
| Storage-local `2773933c05a`, date restriction first | 1,944 | 111 | 150,516,417 | ~77 s |
| LAN `0c1c4157cfd`, date restriction later | 53,727 | 3,042 | 4,204,431,894 | Capped at 2,400 s |
| `0c1c4157cfd` with date-first placement | 1,944 | 111 | 150,516,417 | Controlled plan replay |
| r3 `96335e9e7b0` (#141) | 248 | 15 | 17,770,273 | 46.13 s |
| r4 `38188a1718e` (#143/#144/#146) | 248 | 15 | 17,770,273 | 9.96 s |

The late-date plan passed more candidates to the correlated scalar aggregate. The
controlled newer build reproduced 1,944 ranges with 17 inner scans and zero
block-cache hits. Both historical lineages already contained #128. This falsifies
the proposed reuse explanation for the observed q35 divergence. The original drill
captured 27.6× as many range reads by the time it was canceled. A timeout supplies
a partial counter and a lower bound on completion time. The grouped #141 plan
removes the correlated executions for the admitted shape. r3 and r4 each logged 15
whole GETs too, for 263 GETs per q35 attempt. The 32 other queries show identical
operation fingerprints and legacy digests between r3 and r4, as does q35. Each
cohort ran once, with totals of 1,148.68 and 1,149.51 s. Attributing the q35 wall
difference to decoding needs a matched control with actual loops and phase data.
The archived follow-up EXPLAIN logged `join_key_pruning=off`. [Date-first
control](../21-cache-performance-plan.md#q35-plan-attribution) · [r3/r4 rows and
settings](../modules/fixtures/tpcds-join-cardinality/lan-sweep.json)

A separate signed #146 replay establishes a narrower result. With the date-key
bound enabled, 16 timed fork and stock executions returned the exact numeric
`16752.74` across both settings and the original pins. One sales alias was able to
consume the completed bound before opening. Object GET + HEAD fell from 1,544 to
885 in that control. In another layout the build bound arrived after first probe
demand and both arms used 959 requests. Keep layout and timing explicit when
reusing these receipts. [Ready
bound](../21-cache-performance-plan.md#published-reader-join-pruning-and-event-evidence)
· [Late-arrival control](../modules/08c-tpcds-hotspots.md)

## Decisions on the original claims

| ID | Disposition | Evidence or next falsifier |
|---|---|---|
| C1 | Retain the 1.36× historical ratio for this workload. | A paired same-input execution can measure engine and integration overhead separately. |
| C2 | Keep the historical gap on its common denominator. | Run both engines against identical Iceberg pins, SQL and typed results for a current engine comparison. |
| C3 | Retain the 32-query AUTO range reduction. | Compare mode variants per pin, including LIMIT, deletes and wide projection. Treat misses and timeouts as measured outcomes. |
| C4 | Keep the LAN throughput observation. | Compare actual decoder ranges, outstanding requests, signing and wait time before attributing the gap. |
| C5 | Close the q35 replay reuse hypothesis. | Reopen a storage investigation only if a fixed-pin, fixed-plan, same-binary-configuration comparison isolates extra authorized opens or requests. |
| C6 | Keep the host and contention observations. | The serial LAN versus three-worker storage-local q4/q28 timings vary host and concurrency together. Repeat on one installation at widths one and three to isolate contention. |
| C7 | Keep decode and local executor work as hypotheses. | Compare inclusive Rust phases, PostgreSQL actual loops and spill, and independent wire activity. Stable bytes and range counts alone cannot rank them. |
| C8 | The existing matcher covers the qualified q1, q6, q35, q33 and q85 shapes. | On a pinned run, compare the original SQL with `agg_pullup` on/off. Separate regular SubPlans, InitPlans and CTE producers and consumers. |
| C9 | Historical digest discrepancies remain unqualified by their legacy protocol. | Use the typed row multiset, retain duplicates and NULLs, and check exact numeric precision against a pinned reference. Tie-sensitive row selection needs its own proof. |

## Review answers and implementation order

1. **Retained state on a rescan.** `ReScanForeignScan` keeps the current
   execution's planned, pinned session and rewinds its task list. It closes the
   active row cursor. The existing cache key is scoped to the authorized storage
   handle and its clones. A fresh handle must establish access at the provider.
   Any future byte retention across task opens requires its own authorization and
   performance proof. [FDW
   rescan](../../../src/backend/access/lakehouse/fdw_exec.c) · [Scoped read
   handoff](../modules/06b-scoped-read-handoff.md)
2. **Existing proof for repeated opens.** #143 qualifies footer lookahead and
   rewind at the original pin.
   `reopened_remote_cache_requires_storage_authorization` proves denial for a
   fresh handle after revocation. The q35 date-first control demonstrates repeated
   inner scans without block-cache hits. If a new discrepancy survives matched
   placement and loop counts, start with two rescans of the same authorized input
   and compare the row bag, exact pin, catalog calls, valid open count, and raw
   range attempts. Add a fresh-handle revocation case before considering any reuse
   change. [File admission and
   bench](../PROGRESS.md#reader-performance-and-host-qualification-status) · [Rust
   cache
   regression](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/cache.rs)
3. **q85/q33 CTE follow-up.** The archived LAN EXPLAIN has zero regular SubPlans
   and a grouped pullup with the gate on, and one regular SubPlan in each query
   with it off. The matcher already handles a CTE backed by foreign input even
   when the repeated read is a local tuplestore. Its local-heap CTE exclusion
   describes a different input. Keep that exclusion unless a pinned counterexample
   establishes a separate worthwhile workload. For a confirmed missed shape,
   preserve the original key equality and collation, duplicate inputs, the strict
   outer comparison, NULL/empty AVG semantics, and volatile and
   unsupported-expression declines. The qualified rewrite uses an INNER join
   because an absent group yields NULL and the original strict WHERE predicate
   rejects that row. Preserve empty-input COUNT behavior through the ordinary
   path. [Archived q33/q85
   plans](../modules/fixtures/tpcds-join-cardinality/lan-sweep.json) · [Matcher
   and equivalence
   proof](../19-query-shape-taxonomy-and-cost-model.md#joined-input-extension-to-entry-1)
4. **Range parallelism stays in the admitted Rust stream.** #141 exposed
   `lakehouse.parallel_small_ranges`, default off, for demand already known to the
   reader. The bounded wire fixture covers overlap and cancellation. #143
   file-open admission, #165 budgeted window growth, and PostgreSQL worker
   scheduling are distinct controls. A host may supply concurrency and memory
   budgets, while the shared reader resolves range eligibility, traces attempts,
   and signs with the same admitted grant. Evaluate one switch at a time. [Range
   overlap](../modules/02c-parquet-range-delivery.md#bounded-range-overlap) ·
   [Budgeted
   windows](../modules/08e-iceberg-join-tiles.md#opt-in-budgeted-read-windows)
5. **Replace the commit bisect with matched attribution.** For a future
   regression, lock SQL bytes, layout, pins, local PostgreSQL statistics, join
   placement, execution loops, cache policy and provider/build first. Capture
   logical I/O beside independent provider attempts and type-checked output.
   Escalate to a bisect only when the discrepancy survives those controls. The old
   r4 q26/q27/q31/q33/q22 wall swings justify repeated, alternating trials if they
   still appear on the current build. [Qualification and cohort
   rules](../modules/08d-join-cardinality.md#historical-lan-rankings-and-qualification)

| Lane | Ship status | Next measurable gate |
|---|---|---|
| P0, q35 amplification | #141 is merged and the original cache attribution is closed. | Keep date-first and grouped variants as regression controls. #142 owns the paired q35 receipt tooling and named SF1/SF10 qualification. |
| P1, PostgreSQL plan and statistics | The grouped rewrite and #145 managed/FDW adapter work are merged. #152/#156/#157 qualify statistical diagnostics. | For q33/q85, use actual CTE producer and consumer loops, rows, temp blocks, memory setting and attempts to identify remaining work. Compare q18/q28 and the broader DNF family using native PostgreSQL costing and independent result qualification. |
| P2, physical reader | Opt-in small-range overlap, bounded opens and opt-in budgeted windows are implemented. The default read-window mode is `off`. | Compare small ranges on/off at fixed AUTO and admission. Evaluate AUTO versus budgeted separately on narrow and wide pins at SF1/SF10. Track first row, completion, requests, bytes and peak memory. A canceled query adds observed spend. |
| P3, evidence and resilience | #144 adds a bounded config-connect retry and typed sweep digests. The fork has `lakehouse.read_profile(true)` for snapshot and reset. #162/#163 add scoped wire telemetry and versioned offline tariff replay. | Replay actual scoped attempts with the correct provider and tariff. Build a labeled corpus only from error-classified, independently checked observations. |

The q18 transient catalog error was a single observation followed by a successful
rerun. The implemented config retry covers a qualifying connection failure once
within the remaining original deadline. Response timeout, HTTP errors and mutation
retries have their own semantics. For phase measurement, load the installed
library before inspecting custom GUCs, use `SET` or valid startup settings, reset
in the same backend through `lakehouse.read_profile(true)`, run one statement,
then read `lakehouse.read_profile(false)`. Reset origin counters separately.
Inclusive timings and successful logical reads cannot be added together or used as
billed attempts. [Catalog
contract](../03-catalog.md#2-rest-catalog-operation-contracts) · [Profile
procedure](../21-cache-performance-plan.md#opt-in-read-phase-diagnostic) · [Cost
contract](../modules/08b-io-cost.md#published-scans)

## Current development replay

### Signed SF1 loopback

The rebuilt `f3c874a965e` release and DuckDB 1.4.4 read the archived 24-table
Iceberg v2 fixture. Both used the same immutable Parquet objects and snapshot
IDs. The PostgreSQL session used 64 MiB `work_mem`, one file-open slot, AUTO
growth, and ordinary planner choices with aggregate pullup enabled. Reader
cache, JIT, gather workers, range overlap, and runtime join-key pruning were
off. DuckDB used one thread and direct pinned Iceberg metadata. Timings and
recorded signed object operations exclude attachment setup. Catalog GETs are
recorded separately. [Replay method](../modules/08c-tpcds-hotspots.md#measurement-and-planner-contracts)

PostgreSQL completed 32 of 34 statements under a 40-second cap. q17 and q28
timed out. DuckDB completed all 34. On the 19 common completions with the
same typed multiset, the single-run totals were 87.45 s and 11.52 s, and
the median per-query PostgreSQL / DuckDB ratio was 4.50×. Compare this
fixture separately from the historical LAN globs and catalogs.

The other 13 common completions matched native PostgreSQL heaps loaded from
hash-verified Parquet at those same pins. The heap controls also agreed with
both engines for q33, q35 and q85 and with DuckDB for the two FDW timeouts.
The native comparisons qualify the completed FDW answers. Use the 19
cross-engine matches as the denominator for the DuckDB timing comparison.

The canceled q17 and q28 attempts made 46,725 and 43,999 recorded object
requests respectively. q17 transferred 1.48 GB and q28 transferred 0.58 GB
before cancellation.
Their plans had three and four nested loops respectively and zero regular
SubPlans. Use the earlier hash and exact-cardinality controls to diagnose
which remote inputs repeat. Compare the native planner's alternatives at
fixed pins and budgets before changing production costing. [Earlier physical
controls](../modules/08c-tpcds-hotspots.md#controlled-physical-alternatives) ·
[Cardinality replay](../modules/08d-join-cardinality.md#ordinary-planner-with-diagnostic-cardinalities)

| Query | Rows | PostgreSQL elapsed / object GET + HEAD | DuckDB elapsed / object GET + HEAD | Regular SubPlans in PostgreSQL |
|---|---:|---:|---:|---:|
| q33 | 79 | 0.322 s / 360 | 0.180 s / 233 | 0 |
| q35 | 1, `16752.74` | 1.572 s / 975 | 0.067 s / 69 | 0 |
| q85 | 100 | 0.374 s / 365 | 0.166 s / 230 | 0 |

With `agg_pullup=off`, a one-run diagnostic for each of q33 and q85 restored
one regular SubPlan. The results and object operations matched the enabled
arms, while elapsed was 7.26 s and 27.37 s respectively. Keep the existing
matcher for these shapes. The long PostgreSQL times for q17/q28 and the
remaining q35 request gap are higher priority.

With AUTO and pin fixed, three pairs per query compared
`parallel_small_ranges=off/on`. q35 medians were 1.582/1.595 s (ranges
1.568–1.612/1.575–1.611 s). q31 medians were 9.726/9.699 s (ranges
9.694–9.736/9.686–9.778 s). Each pair preserved the typed result and the
exact recorded object operations and bytes. The intervals overlap. Keep
the default off and qualify a higher RTT profile separately. Evaluate
budgeted growth as its own arm. [Current replay receipt](../modules/fixtures/tpcds-join-cardinality/develop-reader-rebaseline.json)

### LAN restart after fixture shutdown

The first UTF-8 LAN attempt was interrupted after an older TPC-DS sweep was found
using the same catalog and store. The old sweep and the two historical local
fixture postmasters were stopped. The rerun used the rebuilt `f3c874a965e`
release package, one backend, 29 verified pins, UTF-8, 4 MiB `work_mem`, AUTO
growth, and range overlap off for the cohort. The package passed all 13
Lakehouse regression groups before the replay. This benchmark measures the
published FDW. #164 has a separate managed staged-read contract and fixture.
[Managed read contract](../15-staged-writes-and-caching.md)

| Query | Partial contended attempt | Clean restart | Range GETs in each |
|---|---:|---:|---:|
| q33 | 43.39 s | 2.50 s | 199 |
| q35 | 21.84 s | 4.56 s | 248 |
| q85 | 38.25 s | 2.39 s | 186 |

These recorded queries had identical typed results, HEADs, range and whole
GETs, and object bytes. The attempts use different source SHAs and observed
background workloads. The table quantifies why the contended timings were
excluded. A code-level speedup claim requires a controlled comparison on
one otherwise fixed setup.

The clean cohort completed all 34 queries, including q85. Across the 33
shared r4 statements, the sum of single-run times was 1,019.96 s versus
1,149.51 s in r4. Logical object operations and bytes matched exactly on
32 of 33. q22 added 12 range reads and 538,938 range bytes. The legacy
ordered digest changed on q3, q30 and q34. Use the typed pinned native
controls for those results. The clean LAN q17 and q28 finished in 24.74 s
and 30.17 s. Their behavior depends on the fixture layout and the plan.
[Per-query receipt](../modules/fixtures/tpcds-join-cardinality/develop-reader-rebaseline.json)

The independent PyIceberg reader materialized the needed columns from the
exact LAN pins into native PostgreSQL heaps. q30 matched the typed multiset
exactly. q3 and q34 had the same rows and nonfloating values. The respective
maximum `double precision` differences were 1.14 × 10⁻¹³ and 3.55 × 10⁻¹⁵.
The FDW rerun reproduced each baseline digest. Keep q3 and q34 outside an
exact-multiset timing cohort until it defines an explicit float comparison
policy. The measured drift is consistent with different aggregation orders.

| LAN overlap control | Complete pairs | Off median (range) | On median (range) |
|---|---:|---:|---:|
| q35 | 3 | 24.93 s (11.67–33.05 s) | 13.71 s (4.51–25.93 s) |
| q31 | 2 | 79.42 s (68.43–90.41 s) | 46.92 s (34.49–59.36 s) |

The completed comparisons preserved the typed multiset and exact logical I/O.
One q31 `on` attempt hit a catalog connection error before the first range
read. The receipt retains its partial metadata work. The q35 ranges overlap,
and the two complete q31 pairs are exploratory. Keep overlap opt-in until a
larger matched remote sample repeats a useful latency reduction and qualifies
the concurrent buffer and cancellation budget.
