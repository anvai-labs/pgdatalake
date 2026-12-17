# Planning tiled Iceberg joins from measured geometry

**Proposal.** Let PostgreSQL choose the join order, join method and any materialization in its normal path search. Give it scoped estimates of intermediate rows and the physical cost of scanning its inputs again. Let the Anvai Lake kernel plan and deliver the eligible file, row-group and range work for the chosen path. A relation returning one row can still require millions of input rows. The first qualification target is the cost of repeating a large remote input in strict inner equijoins.

## What the SF1 and SF10 events establish

The signed LAN runs used the PostgreSQL 20devel fork with PR #152 plan-row instrumentation, the same SQL at each scale and separately pinned Iceberg inputs. Stock PG19 path and timing qualification is a separate gate. The completed diagnostic hash controls visited each foreign scan once. The ordinary executions timed out. The counts sum successful backend logical HEAD, ranged, whole and streaming object reads. Physical retries, failures, dispatched work still in flight at cancellation and catalog traffic require separate instrumentation before reconciling a provider bill. Completion latency includes fetching the result. MB is decimal.

| Scale and query | Completed hash control | Object requests | MB | Groups examined / pruned | Ordinary requests at timeout |
|---|---:|---:|---:|---:|---:|
| SF1 q18 | 22.92 s | 1,619 | 23.69 | 20 / 0 | 5,725–8,893 at 100 s |
| SF1 q28 | 21.51 s | 1,663 | 37.41 | 20 / 0 | 8,601–8,608 at 100 s |
| SF10 q18 | 185.30 s | 15,272 | 270.70 | 139 / 0 | 6,071 at 75 s |
| SF10 q28 | 207.20 s | 15,602 | 405.98 | 139 / 0 | 2,908 at 75 s |

SF1 figures are medians of two completions. SF10 has one completion per control, and the ordinary arm's shorter cap leaves its full cost and time unknown. The control discouraged nested loops across the statement. Join-key pruning was off and the reader ran at width one. These arms establish achievable one-pass I/O and show what remains after avoiding repeated reads. They do not establish the benefit of range overlap or a production planner change. [Plans, pins, events and planner sensitivity trials](fixtures/tpcds-join-cardinality/scale-plan-replay.zip)

**A useful predictor with a narrow scope.** For each of three fact/date joins, take the observed SF1 qualifying rows divided by the pinned fact row count, then multiply by SF10's fact row count. Across q18 and q28 the six SF10 predictions differ from the measured rows by 0.21–1.28%. PostgreSQL estimated 41,177 for q28's catalog/date join at SF10 and observed 1,498,004. The filtered customer/item overlap between catalog sales and returns changed from 7 rows to 12 while both facts grew roughly tenfold. Scaling that output tenfold would predict 70. These observations motivate estimating date coverage and composite overlap separately. Cross-scale density transfer here is a retrospective sensitivity test on related generated data. Production needs statistics scoped to the actual input.

**Can plain EXPLAIN make the decision?** We ran 26 EXPLAINs across the two scales, with fresh ANALYZE in isolated PostgreSQL instances. All three join methods were enabled. The benchmark hook changed only selected join-relation row estimates before normal path enumeration. The arms supplied three observed fact/date counts, the filtered four-relation overlap alone, both together, and a sensitivity interval around that overlap. SF10 also tested date counts projected from SF1. Each scale had its own ordinary arm and reported zero backend origin operations during these EXPLAINs. The earlier ANALYZE incurred reads.

| Case | Remote fact below a repeatable inner branch in plain EXPLAIN |
|---|---|
| SF1 q18 | Ordinary exposed store sales. Supplying all four counts exposed catalog sales. |
| SF1 q28 | Ordinary and the four-count arm both exposed store sales. |
| SF10 q18 | Ordinary exposed store sales. Four counts exposed catalog sales. Changing just the sparse count from 17 to 4 removed both sales facts from exposed branches. |
| SF10 q28 | Ordinary and date-only exposed store sales. Adding the measured 12-row overlap put the small input under Materialize. Counts of 3 and 12 shielded both sales facts. At 48, catalog sales was exposed again. |

Here *exposed* means a Foreign Scan beneath a nested-loop inner child, without an intervening Materialize, Sort or Memoize. It identifies a candidate for inspection. Actual reopens depend on demand, changed parameters and the executor's ability to reuse a hash build or spool. The four observed counts describe only subtrees visited by the completing hash plan. Other candidate join orders can require different subsets. The earlier SF1 probe with broader subset coverage improved q18 and q28 on a different fixture, while q68 used 92% more requests. Neither a root-row match nor an accurate estimate for the winning plan's observed edges establishes the best physical path. [Prior executed controls](08d-join-cardinality.md#ordinary-planner-with-diagnostic-cardinalities)

**Executed native plan.** We repeated ANALYZE in another isolated SF10 instance, supplied the same four diagnostic row estimates for q28, and executed unchanged SQL with all join methods enabled. The plan retained three nested loops. Its central join had this shape (actuals from the event).

```text
Nested Loop
  Hash Join                     259,750 filtered store-sales rows
  Materialize                   259,750 loops, 3,117,000 local rows delivered
    Hash Join                   12 rows built once from filtered catalog sales and returns
```

Each of the eight foreign scans ran once. Two dimension scans recorded a rescan callback and each opened one file. The three fact scans recorded zero such callbacks. The candidate returned the same typed one-row result as the SF10 hash control and used precisely the same 139 HEADs, 15,432 range reads, 31 whole reads and 405,975,384 bytes. It finished in 191.95 s versus 207.20 s for the earlier hash control. Each ran once. The evidence confirms that ordinary planning can produce one-pass remote access while retaining nested loops. The comparison gives no reliable latency winner, and the capped ordinary SF10 arm gives no completed cost comparison. No production estimator supplied these counts. [Candidate, sensitivity arms and control events](fixtures/tpcds-join-cardinality/scale-plan-replay.zip)

## File pruning on single-group files

On two local Lakekeeper pins, `catalog_sales` has one Parquet group per file.
A stock PG19 diagnostic joined sales to the same 91-day date interval used
by q35 and grouped matching sales by date key. Every arm returned the same
91 key/count pairs as Trino 484, totaling 41,512 sales at SF1 and 413,940 at
SF10. The fresh foreign tables had no collected ANALYZE samples. PostgreSQL
chose a merge join at both scales. Turning on the existing hash-build hook
left its fact-file count, GET count and response bytes unchanged.

| Joined date-count query | SF1 fact files / object GETs | SF10 fact files / object GETs |
|---|---:|---:|
| Ordinary merge, hook off or on | 6 / 38 | 55 / 191 |
| Diagnostic hash, hook off | 6 / 38 | 55 / 191 |
| Diagnostic hash, hook on | 4 / 32 | 20 / 86 |
| Merge plus an exact, precomputed probe bound | 4 / 32 | 19 / 83 |

Separate checks of manifest and footer minima and maxima each classified
2 of 6 SF1 files and 36 of 55 SF10 files as disjoint from the date domain. The SF10 runtime hash opened one
more file than the literal control. The ordinary executor can request a probe
row before the hash build completes. Attribute that extra open with an event
before changing executor scheduling. GET totals include object metadata and
data responses on the signed recorder. Wall times have one observation per arm.
[Query, snapshot pins, wire counts, bytes and EXPLAIN evidence](fixtures/tpcds-hotspots/single-group-file-bound.json)

Next compare the same shapes after ANALYZE and on broad or unclustered
domains. Give PostgreSQL a kernel estimate of eligible files, required build
work and expected request/byte savings during ordinary path comparison. The
adapter owns join order, sort costs, first-row semantics and permission checks.
A merge-join candidate that consumes a sealed domain needs an explicit build
dependency or an already-available bound. Preserve the exact SQL join in
every candidate. Compare bounded read batching only after matching the
surviving file and row-group set. [Physical pruning contract](02c-parquet-range-delivery.md#original-position-receipt)

## Qualification of budgeted read windows

On the signed SF1 and SF10 pinned store-sales scans, AUTO and `budgeted`
returned identical typed column counts and sums, opened the same files and
examined the same row groups for a six-leaf projection. Their `LIMIT 1` controls had
identical request counts by operation and identical body bytes. The
recorder observed zero LIST calls and zero whole Parquet GETs.

| Pinned scan | Range GETs, AUTO → budgeted | HEADs / other GETs per arm | Body MB, AUTO → budgeted | Elapsed, AUTO → budgeted |
|---|---:|---:|---:|---:|
| SF1 | 1,267 → 279 | 8 / 3 | 22.18 → 20.55 | 19.49 → 6.63 s |
| SF10 | 12,530 → 2,555 | 73 / 2 | 247.23 → 231.94 | 173.90 → 57.79 s |

These are one paired signed LAN observation per scale. Exact decoder demand
can exceed the growth-window cap, so the largest requested range does not
measure retained window memory. The measured build defaulted to `off`. PostgreSQL and host-facing embedded requests now inherit `budgeted`. Raw internal handles remain `Off`. The
runner reproduces the two scans through an isolated PostgreSQL cluster on
the same authorized pins, with cache and parallel file opens disabled.
[Signed observations](fixtures/tpcds-join-cardinality/budgeted-window-qualification.json) ·
[Replay script](../../../scripts/perf/budgeted_window_replay.py) ·
[Read-window policy](02e-read-window-policy.md#deterministic-auto-mode)

## Candidate mapping

The [file-reader contract](02f-file-reader-dispatch.md#delivery-dependencies) gates each codec-specific candidate on an executable reader and qualified geometry. The current range and row-group receipts cover Parquet.

Use a small set of executable alternatives for each eligible subproblem. A join tree can contain several of them. Treat the ordered, disjoint file assignment as the tile boundary. Estimate and prune once against a given qualified inventory before forming the surviving work. A key batch that overlaps earlier files must not silently duplicate a remote scan.

| Geometry known at the decision point | Candidate and competing cost |
|---|---|
| Few demanded probes, early consumer stop or a genuinely selective parameterized access path | Keep native nested loops where an outer key reaches a cheap inner access. Price distinct bindings, coverage per binding, time to first row and likely misses. A LIMIT above a blocking aggregate or sort gives no comparable early-stop credit. |
| Many probes into a wide object scan, weak evidence about the sparse overlap | Compare a native hash join, a materialized small inner with local rewinds, and any viable merge join. Charge the full projected probe pass, build rows and width, repeated local comparisons, skew, spilling and re-reading. Keep nested loops over inexpensive local rows. |
| Ordered inputs on the join keys | Credit a merge path only for ordering the host can prove and deliver across the entire input. Include new sorts, spill, duplicate runs and mark/restore. File or partition min/max alone cannot supply PostgreSQL pathkeys. |
| Many repeated parameter values or CTE consumers | Compare distinct-key Memoize or a shared materialized result against independent scans. Check parameter and visibility identity, cache capacity, eviction, spill and branch-specific projection. A cached hit has local cost. A miss can reopen remote work. |
| Complete selective build domain over clustered probe keys | Offer a build-before-probe path if the host can represent that dependency. Charge incremental wait, domain construction and any replay once. Seal every producer partition at successful EOF. Apply proved exclusions by field ID at manifest/file and footer granularity where supported. Retain the exact join, residuals, deletes and multiplicities. Broad bounds or unknown metrics retain coverage. |
| Several due column chunks remain after pruning | Have the kernel compare exact reads, bounded unions and bounded concurrent reads on identical coverage. Charge gap bytes, request waves, bytes in flight, cancellation and discarded lookahead. A single large file can benefit within a group. A many-file scan can also overlap metadata opens within the host grant. |

The q35 pinned control illustrates the ordering. An exact date bound reduced relevant sales groups from 145 to 13. An item bound added no coverage reduction. In the matched DuckDB range-policy controls, saving 41 requests transferred an extra 11,421,350 bytes, about 272 KiB per request saved. Use this as a measured tradeoff on that layout. It supplies neither a universal gap threshold nor a PostgreSQL speedup estimate. [Matched result and measurements](fixtures/q35-duckdb-comparison.json)

## Host and kernel contract

1. **Obtain local evidence.** At ANALYZE, publish or background refresh, build bounded field-ID-keyed fact-key frequencies, date-domain coverage and coordinated composite-key summaries for recurring eligible edges. Track duplicate weights, null fractions, skew, conditional predicate coverage, sample error, refresh cost and age. For a covered equality edge its pair count is the sum of left frequency times right frequency over common full keys. Marginal NDVs alone cannot estimate correlated ticket/item/customer keys. Even exact pair counts can misstate a larger join. With R(a)={1} and T(b)={1}, a bridge S(a,b) containing (1,1) and (2,2) produces one three-way row. Replacing its rows by (1,2) and (2,1) gives zero, with both adjacent pair counts still one. Require joint or conditional evidence covering the complete estimated subset, or leave its native estimate in place. Limit retained predicates and subsets by reuse and expected avoided cost. Cache by table UUID, pin or certified cut, field IDs and comparison semantics, relation occurrence, normalized filters and parameter scope, visibility/authorization scope and summary version. Unknown or mismatched evidence gets the ordinary estimate. Query IDs and alias strings belong only in experiments.
2. **Estimate whole paths before execution.** The kernel returns a portable vector for each legal physical scan alternative with expected first-pass and repeat requests by class, transferred bytes, first-batch and completion cost, work and memory, plus uncertainty and assumptions. The host supplies expected demand, projection including hidden fields, execution capabilities and grants. PostgreSQL's GetForeignRelSize and GetForeignPaths can consume local estimates. For a supported ordinary unparameterized join relation, joinrel_setup_hook runs after native sizing and before path enumeration. Start with ordinary RELOPT_JOINREL instances over individually admitted base relations and verify the entire subset and its represented predicates are eligible strict inner equalities with the covered local filters. Check self-join occurrence identity. Decline partitionwise child joinrels, lateral or parameterized scopes, outer/semi/anti boundaries, security barriers, unsupported operators and volatile expressions until qualified. The type of the most recent join alone is insufficient. Supply a canonical estimate for the whole supported join subset independent of discovery order. Keep PostgreSQL's native CPU, hash, sort and materialization costs where already charged. Map remote work into PostgreSQL scalar startup and total cost at a documented calibration. Replace the FDW's existing 10 × baserel pages I/O proxy in the eligible path and charge any retained local tuple CPU work once. Model workers' shared I/O without dividing requested bytes by worker count. [PG19 FDW planning](https://www.postgresql.org/docs/19/fdw-planning.html) · [Join relation setup](../../../src/backend/optimizer/util/relnode.c) · [Current FDW paths](../../../src/backend/access/lakehouse/fdw_plan.c)
3. **Represent physical differences explicitly.** PG19's cost_rescan normally reuses a foreign path's first-pass costs. It already has distinct formulas for Materialize, Memoize, Sort and some hash joins. Start by correctly pricing a cold foreign path and letting those native nodes compete. If repeated access has distinct physical behavior, offer a costed, executable reuse or parameterized path with a documented rescan contract. A different estimate alone cannot make PostgreSQL use a separate FDW callback for rescan pricing. If native paths cannot express the needed difference, test a narrow upstream rescan-cost seam or an extension-owned alternative against stock PG19 before promotion. An arbitrary increase in scan startup can penalize a single pass as well. [Rescan costing](../../../src/backend/optimizer/path/costsize.c) · [Cost counterexamples](08c-tpcds-hotspots.md)
4. **Bind the selected contract.** Put field mappings, dependency and policy version in plan-private data. An actual domain requires a complete authorized producer for this execution. For build-before-probe, use a costed extension-owned path with an explicit build child and deferred probe opening. A base FDW callback alone cannot promise this order. Invalidate on changed parameters, pin or visibility, and honor cancellation and host error semantics. For a managed TableAM path the host must certify the base-plus-overlay cut and account for overlays on either side. A base FDW callback does not cover this route. Python and ProximaDB can provide the same typed evidence, grants and bindings and use the Rust file/group/range machinery with their own optimizer. [Shared physical tiles and existing opt-in coverage](02d-embedded-published-reader.md#physical-tile-selection) · [Managed cut](03-managed-visibility.md#published-file-scheduling-after-cut-selection)
5. **Constrain the search and the execution.** Bound summaries and candidate generation per join subset and memoize their estimates within the planning invocation. Vary the sparse edge over its confidence interval and price cold reopens versus shielded local rewinds. Prefer a qualified path whose advantage survives the interval and deployment budgets. When the choice flips, collect the discriminating statistic or keep the qualified fallback. Do not enumerate the Cartesian product of every file width, range gap and join order. The kernel refines read geometry within the chosen path on demand. Coordinate grants across queries and workers for opens, in-flight bytes, decoder and retained memory, including retries. A query/session can ask for more parallelism up to the available server/deployment ceiling. Serial service remains viable when the grant is one. [Admission scopes](02d-embedded-published-reader.md#setting-scope-and-capacity-across-connections)

A candidate that preserves the calibrated projection and within-file coverage
can use the shared whole-file forecast during qualification. Pass the surviving
file ordinals after pruning. Account for one shared metadata traversal per
physical scan. LIMIT, repeated demand, a different metadata traversal, or a
changed within-file predicate needs its own evidence. A candidate with a
known set of retained groups can use the per-file shadow estimator when its
physical leaves and group-local range boundaries are certified. A managed
cut can transport more leaves than the SQL expression references when its
[projection admission](03-managed-visibility.md#column-projection-on-a-certified-cut) falls back. The next
planner gate is to bind those physical facts locally before comparing paths.
[Whole-file forecast](08f-shadow-estimates.md#whole-file-forecast-and-partial-demand) · [Manifest and row-group qualification](08f-shadow-estimates.md#manifest-traversal-and-within-file-coverage) · [Projected-range forecast](08f-shadow-estimates.md#projected-ranges-after-row-group-pruning)

## Pricing and EXPLAIN

Price remote repeat work at the point where it happens. If a nested loop starts its inner input L times, charge the first pass plus the expected cost of the other L−1 starts, conditional on reaching that input. A spool pays for one remote input plus local writes, reads and any spills. A memoized parameterized scan pays remote costs on misses, including evictions. A hash build retained across a rewind can save the build while its probe input still reads objects again. Bound an early consumer's expected work by what its children actually have to produce. Count the same read or build once in the whole-path comparison.

For each range union compare the extra gap bytes divided by effective throughput with the request wait removed from the critical path. For example, a 256 KiB gap costs 3.125 ms at an assumed 80 MiB/s. It can pay for a saved serial 10 ms wait, while two already-overlapped reads may save almost no critical-path time. Charge each physical attempt separately with the deployment's provider tariff and billed transfer terms. Record object-body bytes even when transfer is free. A request cap, a byte cap and a latency target can select different feasible paths. Apply the deployment's limits and objective first. For the default release gate require a joint reduction in cohort latency and request cost within the byte budget. A deliberate tradeoff needs its own named policy and evidence.

PostgreSQL compares scalar costs. The adapter can expose a calibrated objective and candidate diagnostics. A hard query-wide spending limit, if explicitly requested, requires execution accounting at actual dispatch across all workers and retries, plus a defined exhaustion outcome. Planner estimates can inform admission. They cannot enforce an invoice or deadline. An unknown budget or unavailable statistic should leave ordinary queries executable under existing deployment policy.

Plain EXPLAIN should show the native nodes and, on an instrumented Lakehouse path, the selected scan policy, evidence scope/version, confidence, estimated object operations and bytes, and any required build dependency. EXPLAIN ANALYZE adds completed loops, opens, requests, bytes, coverage, spill, grants, fallback and first-batch/completion measurements as available. Identify statement-level counters as such. Per-scan attribution requires per-scan instrumentation. Keep raw keys, query text, authorization data and small sensitive counts out of shared diagnostics unless the host explicitly permits disclosure. Plain planning should use zero catalog/object I/O under this local-summary policy.

## Implementation and promotion order

| Stage | Deliverable and falsification test |
|---|---|
| 1. Shadow estimation | Implement the typed statistics and scan-cost inputs in the shared core with an adapter that maps PostgreSQL operators, fields, demand and authorized scope. Compare predicted rows, request attempts and bytes to held-out events, including unobserved candidate join subsets sampled offline. Measure planning time and memory as relation count grows. A favorable fit to the chosen path alone does not qualify the estimator. |
| 2. Native path selection | Opt in to canonical join estimates and calibrated foreign path costs with normal PostgreSQL join methods. Ablate cardinality-only, I/O-only, and combined estimates. Show the chosen path in ordinary EXPLAIN. Retain the ordinary host path when portable capabilities are missing and ordinary PostgreSQL costing for unsupported inputs. Validate generic and custom prepared plans, changing parameters, uncertain sparse edges, cheap nested loops and memory-limited spills. |
| 3. Physical selection | Compare the executable build dependency against an immediate scan on clustered and unclustered layouts, narrow LIMITs, deletes, a changed binding, and a managed cut with visible overlay keys. With coverage fixed, compare serial exact reads, range unions and bounded concurrency under both single-job and concurrent service. Verify identical typed results and peak grants, time to first row, completion, bytes and request cost. |
| 4. Qualification and learning | Freeze the union of the latency and request top 20 per cohort. Run alternating, equal-cap, repeated arms on pinned SF1 and SF10, with completion references and representative negative controls including q54/q68. Report paired uncertainty and cancellations with spend through cancellation, then validate held-out snapshots, layouts and contention. Gate fork FDW, stock FDW, managed TableAM and embedded hosts independently. |

Use the telemetry switch already defined by the host. Keep stable features (plan/feature version, status, objective, elapsed time, request counts and bytes) typed in the training view. Store optional scoped estimates, confidence, choices, plan-node links, actual loops, coverage and grant details in versioned JSONB. Missing, truncated and canceled observations have distinct meanings. Separate values available at planning from labels first observed at execution. The planner must work with capture off. Keep learning in shadow mode until it improves held-out decisions under the same constraints. [Existing event and training contract](../19-query-shape-taxonomy-and-cost-model.md#reader-event-and-training-columns) · [Cohort gates](08d-join-cardinality.md#historical-lan-rankings-and-qualification)
