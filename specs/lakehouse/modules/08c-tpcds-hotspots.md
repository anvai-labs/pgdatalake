# SF1 TPC-DS reader hotspots and planner decisions

q45 benefits from normalizing a correlated count-existence test. q98 already has a semi join and an anti join. q28 has a composite fact join and no subquery. Both q98 and q28 complete much sooner when PostgreSQL considers a different physical plan on the replay fixture. Each calls for a different planner decision.

[Follow-up on filtered join estimates and the combined latency and request target](08d-join-cardinality.md)

## Returned values and performance qualification

A completed FDW run can faithfully record a wrong answer. In the signed SF1 replay, q22 returned zero rows with either join-bound setting. The original SQL on native PostgreSQL tables loaded from the same Parquet files returned 100. A mixed date/timestamp filter had discarded all 61 qualifying dates before PostgreSQL could recheck them. After the correction both FDW arms returned the native 100-row digest. The original DuckDB SQL also returned 100 but with different values. Explicit integer division in a separate DuckDB control reproduced the PostgreSQL digest. For q35 the native heap, both FDW arms and the original DuckDB query returned the exact numeric value 16752.74. [Pinned inputs and result digests](fixtures/tpcds-hotspots/native-result-audit.json)

Use the original SQL on native PostgreSQL tables over the same typed, pinned data as the result reference for PostgreSQL optimizations. Capture the fully fetched row count and typed digest per execution. Preserve duplicates, exact numeric values and NULLs. Check order separately when SQL specifies it and account for ties at a LIMIT. Publish completion status, SQL and input hashes, engine settings and the measurement scope with every comparison. Apply cost and latency comparisons only to equivalent completed results. Keep canceled and different results visible for diagnosis. Historical q22 timings on the affected fixture are ineligible as performance or training wins.

PostgreSQL evaluates floating-point comparisons locally. A date or timestamp constant names its unit in the pruning interface, a decimal constant is text that names its kind, and all three are pushed; an integer is a JSON number there and text a JSON string. *(Superseded 2026-12-23: date and timestamp comparisons stayed local.)* *(Superseded 2026-12-24: decimal comparisons stayed local.)* Enabling another type requires agreement between the PostgreSQL comparison semantics, the Iceberg field and the physical Parquet statistics, including precision, time zone, rounding and NaNs. The shared kernel admits a group for a strict greater-than condition when its maximum exceeds the literal. Unknown comparisons retain candidates for the caller's exact filter.

### Independent SF10 inputs for the stock reader

The [stock comparison](fixtures/stock-heap-equality-sf10.md) made
its native copies through the FDW. A decoding error shared by those
copies and the foreign scans could go unnoticed. For new comparisons
use the [independent load](fixtures/stock-native-inputs-sf10.md).
It reads each of the 24 snapshots with PyIceberg and copies typed
columns into PostgreSQL without using the extension to read rows.

Recheck the identities against the foreign bindings for each new
comparison. Require matching ordered column names and SQL types.
Keep the result, order and tie checks above. A successful input load
alone qualifies no query.

The [independent comparison](fixtures/stock-results-sf10.md)
matches 102 of 103 statements with native runs of the unchanged SQL.
File 1 exceeds a two-hour native cap. Its foreign result equals that
of an equivalent native statement.
For ordered statements use PostgreSQL peer groups to check sequence
and retain every boundary peer when judging a limited result.
Only for pinned files 1, 33 and 85 may a comparison instead use
the [single-pass check][full-key] under its stated preconditions.
All output columns are sort keys. Check native order and require
an identical typed sequence, including duplicates.

[full-key]: fixtures/stock-results-sf10.md#full-ordering-keys

### Independent native replay of the 63 SF1 queries

Stock PostgreSQL loaded all rows of the 24 pinned Parquet files into native tables. The corrected FDW read the same files through Iceberg. Each ran the original SQL with a 25-second statement cap. Native PostgreSQL completed 56 queries and the corrected FDW completed 54. All 51 pairs with two complete results matched on row count and typed multiset digest. The other 12 pairs lack a complete result from at least one arm. The replay checks returned values and multiplicity. Ordering and ties at a LIMIT require separate evidence. [Native executions](fixtures/tpcds-hotspots/result-audit/native-pg-sf1-returns.json) · [Corrected FDW executions](fixtures/tpcds-hotspots/result-audit/corrected-fdw-sf1-returns.json)

| Signed SF1 comparison with native PostgreSQL | Matched | Different | Incomplete |
|---|---:|---:|---:|
| Archived FDW, join bound off | 48 | 1 (q22) | 14 |
| Archived FDW, join bound on | 50 | 1 (q22) | 12 |
| Archived DuckDB, original SQL | 34 | 20 | 9 |
| Corrected FDW, join bound off | 51 | 0 | 12 |

Of the 20 original FDW/DuckDB disagreements, the historical FDW matched native PostgreSQL on 19. All 106 completed historical FDW executions in the two original arms also reconciled their object HEADs, combined GETs and response bytes to the independent wire recorder. The workbook keeps request classes, byte counts, censored runs and illustrative request prices separate. Its q98 ANALYZE results describe the pre-correction reader. The corrected q98 default plan reached the 25-second cap. Run the paired cost experiment again before attributing those savings to the current build. [Performance and cost workbook](fixtures/tpcds-hotspots/result-audit/reader-performance-and-cost.xlsx)

The independent Lakekeeper SF1 q22 run returned zero rows from native PostgreSQL, the corrected FDW and DuckDB. On SF10, all three returned the exact q35 numeric value 241680.96. Lakekeeper's SF10 `tpcds` namespace lacked `inventory` for this audit, so q22 has no SF10 result or timing. These are single-run correctness checks. The receipts identify each table UUID and snapshot. [SF1 q22](fixtures/tpcds-hotspots/result-audit/sf1-lakekeeper-q22.json) · [SF10 q35](fixtures/tpcds-hotspots/result-audit/sf10-lakekeeper-q35.json) · [SF10 q22 missing input](fixtures/tpcds-hotspots/result-audit/sf10-lakekeeper-q22.json)

From the repository root, run `python3 -m unittest discover -s scripts/perf -p test_native_result_audit.py -v` to verify the SQL hashes, pinned-file identities, recorded comparisons and original wire totals.

## Ranking and coverage

The retained SF1 data contains 863 statement records across 14 cohorts. The primary ranking uses the broad DS3 AUTO sweep, with 98 completions and five cancellations across 103 SQL files. Each completion has one timed execution. qN identifies the repository file `queryN.sql`. The replay uses the union of the per-cohort top 20 by completed latency, object requests or object bytes, plus the DS3 timeout watchlist. It covers 63 distinct files. Ties use ascending file number. [All cohort ranks](fixtures/tpcds-hotspots/sweeps.csv) · [Per-query plans, coverage, result checks and decisions](fixtures/tpcds-hotspots/plan-decisions.csv)

Rank within a cohort so that different binaries, engines, layouts, workers and partial sweeps keep their own denominators. The inventory includes both full DS3 exports, the partial OFF export, four LAN arms, two DuckDB sweeps, the pg_duckdb subset, two reference exports and the retained or documented DS3 retries. A retry has its own row. Historical short digests only compare within their original protocol. The five-run q35 comparison uses separate pins and is documented independently. [q35 range and pruning comparison](fixtures/q35-duckdb-comparison.json)

The 98 AUTO completions used 4,843.43 summed statement-seconds, 177,365 requests and 4.393 GB. Each metric’s top 20 accounts for 79.3% of completed latency, 79.7% of requests and 72.6% of bytes, respectively. Summed statement time includes concurrent workers. Request count includes object HEAD, range GET and whole GET. Total body bytes and request count measure separate contributors to cost. Catalog calls are separate. No cloud bill or CPU charge was measured.

| Rank | Latency leader | Seconds | Request leader | Requests | Byte leader | MB |
|---:|---|---:|---|---:|---|---:|
| 1 | q98 | 684.70 | q28 | 36,085 | q95 | 935.22 |
| 2 | q95 | 659.76 | q98 | 24,702 | q28 | 636.25 |
| 3 | q28 | 628.22 | q68 | 18,259 | q68 | 315.31 |
| 4 | q4 | 477.37 | q18 | 10,400 | q35 | 150.57 |
| 5 | q68 | 278.71 | q58 | 10,295 | q58 | 135.71 |
| 6 | q58 | 189.49 | q95 | 8,780 | q18 | 120.19 |
| 7 | q18 | 166.13 | q84 | 3,481 | q98 | 118.65 |
| 8 | q99 | 166.08 | q82 | 3,335 | q31 | 102.74 |
| 9 | q35 | 76.63 | q4 | 3,210 | q4 | 86.00 |
| 10 | q82 | 60.64 | q45 | 2,712 | q84 | 70.43 |
| 11 | q84 | 56.61 | q79 | 2,496 | q48 | 59.86 |
| 12 | q13 | 49.66 | q13 | 2,432 | q9 | 58.43 |
| 13 | q31 | 47.33 | q7 | 2,241 | q86 | 53.75 |
| 14 | q25 | 46.46 | q30 | 2,095 | q5 | 51.71 |
| 15 | q24 | 46.43 | q35 | 2,070 | q42 | 51.23 |
| 16 | q45 | 44.12 | q72 | 2,010 | q43 | 51.23 |
| 17 | q7 | 42.57 | q50 | 1,700 | q13 | 51.07 |
| 18 | q30 | 42.23 | q25 | 1,682 | q81 | 49.14 |
| 19 | q79 | 41.06 | q83 | 1,663 | q23 | 47.11 |
| 20 | q72 | 35.89 | q52 | 1,641 | q82 | 45.22 |

### Canceled statements

The five cancellations account for 181,455 observed requests and 4.242 GB before cancellation. Their final latency and completion costs are unknown. A missing counter or an incomplete run is never encoded as a zero-cost completion in the rankings.

| Query | Observed requests | Observed MB |
|---|---:|---:|
| q14 | 61,089 | 560.74 |
| q15 | 61,148 | 562.99 |
| q54 | 30,416 | 306.88 |
| q76 | 16,514 | 1,689.02 |
| q89 | 12,288 | 1,122.83 |

## What both EXPLAIN plans show

PostgreSQL produced four EXPLAINs per query. Across 63 queries the aggregate pull-up switch changes the full Plan subtree for q1, q6, q35. The reader join-bound switch changes 0 Plan subtrees. With pull-up enabled the queries containing regular SubPlan children are q10, q45. InitPlans, hashed membership and repeated CTE scans have separate execution behavior. DuckDB planned 61 original files. The archive includes original errors and separately tagged dialect-adjusted plans where available. [Complete EXPLAINs and execution events](fixtures/tpcds-hotspots/explain-and-runtime.zip)

| Query | What PostgreSQL and DuckDB do | Planner decision |
|---|---|---|
| q45 | PostgreSQL evaluates a scalar aggregate 245 times, with 245 inner item scans in EXPLAIN ANALYZE. DuckDB uses a delimiter join of type SINGLE to process correlated keys. Writing the original existence test as `EXISTS` lets PostgreSQL choose a hash semi join. Both item scans then run once. | Add a narrow, equivalence-checked count-existence rule to the PostgreSQL rewrite seam. Let the existing PostgreSQL semi-join planner choose the implementation. |
| q98 | PostgreSQL already lowers `EXISTS` and `NOT EXISTS`. Its default plan has three nested loops, including a semi join against a second 719,384-row web-sales scan. DuckDB uses hash joins with ANTI and RIGHT_SEMI delimiter pipelines. | Improve anti-join cardinality and inner rescan costing. Keep the order-number equality and the different-warehouse residual. Include the cost of repeatedly reopening small dimensions. |
| q28 | PostgreSQL uses three hash joins and four nested loops for inner joins among sales, returns, dates, store and item. DuckDB uses seven hash joins. PostgreSQL can produce seven hash joins on the unchanged SQL. | Estimate filtered composite-key joins and the number and cost of inner invocations. A second rewrite hook has no subquery to act on. |
| q35, q1, q6 | The existing pull-up switch already removes the correlated aggregate on these shapes. DuckDB uses delimiter joins. | Keep the existing logical hook. Cost the resulting grouping, join order, bound readiness and physical coverage separately. |
| q10 | PostgreSQL implements the OR of two channel-existence tests as hashed SubPlans. DuckDB uses mark joins for this disjunction. | A hashed membership build differs from q45's per-outer-row aggregate. Test key-set union only if its build, memory and spill costs warrant it and preserve OR semantics and outer multiplicity. |
| q31, q92 | Independent one-row aggregate outputs participate in cross joins. Discouraging nested loops leaves the measured object-request counts unchanged. | Evaluate sharing a scan across compatible aggregates, taking care with DISTINCT, conditional evaluation and empty inputs. Keep cheap one-row nested loops eligible. |

**q45 controlled rewrite.** Five alternating-order pairs returned the same single nonempty result and typed digest, also matched by the original DuckDB query. PostgreSQL medians were 4.947 s and 0.044 s. Every original execution used 4,186 requests and 21,032,541 bytes. Every rewritten execution used 38 requests and 323,285 bytes. Limit the proof to a built-in ungrouped scalar `count(*) > 0` with preserved correlation, predicate truth, visibility, collation and outer multiplicity. Start with pure, safe quals and no grouping, HAVING, LIMIT/OFFSET, volatile behavior, locking or security-barrier crossing. Retain the original when equivalence is unproven. PostgreSQL probes with duplicate keys, NULLs, unmatched keys and an empty build agreed. A nullable `count(expr)` changed the answer on a qualifying row with a NULL expression. The archive includes that counterexample and both executed ANALYZE plans.

**q98 cardinality and traffic.** In the plan census, web sales joined to Oklahoma addresses was estimated at 16,213 rows. Counting that exact subexpression on the SHA-verified pinned data produced 16,668. After excluding orders with returns it estimated one row. The actual count was 4,509. The date join then left 131, all 131 passed the different-warehouse test, and eight fact rows reached the aggregate. In a separately analyzed 20-second default replay the recorder observed 5,668 web-sales range GETs and 8,333 web-site ranges. The PostgreSQL hash alternative finished in 1.363 s with 962 total object requests and matched the typed DuckDB result (seven distinct orders, shipping 7,967.76 and profit −3,100.53). The q98 ship-date envelope intersects all 44 web-sales groups. This pin makes a poor justification for a date-bound override.

**q28 cardinality and traffic.** The returns/date join was estimated at 812 rows and produced 25,829. Joining those returns to catalog sales on customer and item was estimated at one row and produced 28. The inner store-sales/date subtree was estimated at 1,131 rows and produced 25,646 per complete evaluation. The default plan places it inside the fact nested loop. The longer unmodified PostgreSQL execution recorded 28 store-sales opens and 4,928 row-group examinations, exactly 28 passes over 176 groups. It issued 15,993 store-sales range GETs before the 20-second cap. The seven-hash alternative finished in 4.490 s with 3,691 total object requests and matched the typed DuckDB result. A date-key interval can separately reduce catalog-sales coverage to 10 of 88 groups. The two other fact-date intervals touch all their groups. The archive's `cardinalities.json` contains each counted subexpression and its exact row count. These are independently counted intermediates, distinct from rows reported by PostgreSQL EXPLAIN ANALYZE.

**Scope of physical intervention.** q18, q54 and q58 also cut observed object traffic markedly with a different join plan. q4 produced the same 6,753 requests in its timed-out default attempt and completed hash alternative. q99's default consumed only 720 requests before timeout, while its completing alternative used 1,056. CPU work, spill, time to first row and total object charges need their own observations. The ordinary PostgreSQL foreign-scan path currently prices startup at zero and uses pages and estimated rows for total cost. The PostgreSQL join coster already considers inner rescans. Its fallback reuses the path’s startup and total costs. Improve the inputs to that calculation and the observed join selectivities first. A small authorized inner side or reusable in-memory build can make a nested loop appropriate. Compare hash, merge, nested-loop and materialization alternatives under realistic memory budgets. Keep merge eligible when ordering and sort costs support it. [Foreign-path costing](../../../src/backend/access/lakehouse/fdw_plan.c) · [Nested-loop and rescan costing](../../../src/backend/optimizer/path/costsize.c) · [Existing aggregate pull-up](../../../src/backend/access/lakehouse/agg_pullup.c)

The longer 120-second default controls used unchanged SQL. q28 recorded 78.703 s and 75,016 observed requests and matched the alternative PostgreSQL result. q98 recorded 50.313 s and 37,897 observed requests and matched the alternative PostgreSQL result.

On related shapes, q17 went from timeout at 20.0 s (17,517 observed requests) to 2.535 s (1,762 requests) and matched the original DuckDB typed result. q32 went from 3.433 s (3,312 observed requests) to 3.352 s (3,312 requests) and matched the original DuckDB typed result.

On q10 EXPLAIN ANALYZE recorded 1 invocation of `SubPlan exists_to_any_1`, 1 invocation of `SubPlan exists_to_any_2`.

DuckDB could not bind the unqualified ORDER BY week column in q76 or parse the unquoted returns alias in q81. Qualifying the projected week column and quoting the alias produced separately labeled DuckDB plans. Those two executions matched the respective PostgreSQL results (100 and 44 rows).

## Controlled physical alternatives

The table covers every tested statement with nested loops discouraged. The default and alternative executions use identical SQL and pins. A PostgreSQL GUC changes the cost of every nested loop in the statement, so this experiment tests the whole plan. Columns show complete seconds and object requests, or the status and partial requests. Both timings are exploratory single executions in separate initialized clusters with ANALYZE. ANALYZE sampling can change join order between the plan census and a timed cluster. Each timed PostgreSQL receipt includes its operator counts. The default arm used a 20-second cap and the alternative used 25 seconds. Full plan captures and the longer q28/q98 controls are archived.

| Query | PostgreSQL default | PostgreSQL loops discouraged | Alternative vs default result | Alternative vs original DuckDB result |
|---|---:|---:|---|---|
| q4 | timeout / 6,753 | 13.079 / 6,753 | incomplete | match |
| q7 | 6.367 / 4,864 | 5.597 / 4,864 | match | different |
| q13 | 9.591 / 6,741 | 6.693 / 5,292 | match | different |
| q14 | timeout / 16,828 | 12.362 / 5,472 | incomplete | different |
| q15 | timeout / 18,568 | 12.735 / 5,974 | incomplete | match |
| q17 | timeout / 17,517 | 2.535 / 1,762 | incomplete | match |
| q18 | 19.639 / 19,329 | 3.481 / 3,333 | match | match |
| q28 | timeout / 16,501 | 4.490 / 3,691 | incomplete | match |
| q30 | 6.305 / 4,687 | 5.517 / 4,687 | match | different |
| q31 | 11.144 / 8,520 | 10.053 / 8,520 | match | different |
| q32 | 3.433 / 3,312 | 3.352 / 3,312 | match | match |
| q35 | 2.194 / 959 | 2.143 / 959 | match | match |
| q54 | timeout / 15,517 | 2.255 / 2,143 | incomplete | match |
| q58 | timeout / 15,116 | 1.357 / 859 | incomplete | match |
| q68 | timeout / 16,544 | 12.004 / 7,415 | incomplete | match |
| q76 | 7.582 / 6,521 | 7.021 / 6,521 | match | incomplete |
| q81 | 4.996 / 2,519 | 5.213 / 2,519 | match | incomplete |
| q89 | 3.429 / 2,033 | 2.810 / 2,009 | match | different |
| q92 | 10.285 / 7,352 | 9.981 / 7,352 | match | match |
| q95 | 1.624 / 915 | 1.008 / 675 | match | match |
| q98 | timeout / 16,280 | 1.363 / 962 | incomplete | match |
| q99 | timeout / 720 | 4.416 / 1,056 | incomplete | match |

## Pruning and result qualification

Complete filtered date-dimension envelopes exclude at least one row group on 27 of 81 inspected scan edges across 46 statements. Other predicates and joins remain in force. Counts use Parquet footer min/max on these immutable files. Unknown statistics retain the group. A possible exclusion estimates physical coverage. It does not establish that an executor delivered the bound before reading or that paying to build it was worthwhile. [Per-edge footer measurements](fixtures/tpcds-hotspots/date-envelopes.csv)

Across 52 completed PG off/on pairs, 52 had identical whole GETs, range GETs, HEADs and object bytes. The enabled arm reported 27 complete bounds before the first pull, 39 complete bounds after it and 10 incomplete bound records across the paired scans. An early bound can still overlap every candidate group. This layout provides no measured wire savings for the automatic rule on those paired executions.

q35 on these all-column pins illustrates the difference between an eligible interval and a useful delivery. The complete 91-key bound arrived after the first pull. Both PG arms made 959 requests and returned 16752.74. The interval overlaps four of 88 catalog-sales groups. Earlier q35 measurements used a different layout and physical plan. A literal bound is a diagnostic upper limit on possible pruning for its scan, and may itself change the PostgreSQL plan.

With ordinary join choices, all three q35 literal-bound runs and all three q95 literal-bound runs hit the 25-second cap. PostgreSQL switched q35 from three hash joins and one nested loop to four nested loops. q95 changed from four hash joins and two nested loops to two hash joins and four nested loops. Repeated dimension reads outweighed the smaller fact coverage. q28 also timed out at 30 seconds with literal bounds and seven nested loops. On q7 the year interval overlaps all 176 store-sales groups and both forms made the same 4,864 object requests in each pair.

The following pairs use the same loop-discouraging setting, one execution per cell. A redundant literal can still change join order or the build side. Raw physical plans allow checking those differences before attributing a change to the reader.

| Query | Original s / requests / MB | Exact bound s / requests / MB | PG typed result |
|---|---:|---:|---|
| q35 | 2.148 s / 959 / 27.87 | 0.176 s / 119 / 3.04 | match |
| q95 | 0.992 s / 675 / 15.79 | 0.922 s / 633 / 14.57 | match |
| q28 | 4.350 s / 3,691 / 57.10 | 2.387 s / 3,128 / 44.00 | match |
| q7 | 5.732 s / 4,864 / 61.60 | 4.534 s / 4,864 / 61.60 | match |

Keep an early runtime bound as an executor-to-reader contract when it is complete and authorized. For a planner-visible estimate of its benefit, distinguish row groups or bytes avoided from selectivity already accounted for by the exact join. Counting the same restriction twice can make a repeated remote inner path look cheap. Examine the build delay, alternative order and avoided scans together.

Across the 63 replay statements, the PG baseline and original DuckDB execution have 30 identical typed multiset digests, 20 different and 13 incomplete comparisons. The different results are q2, q7, q9, q13, q19, q22, q23, q29, q30, q31, q34, q39, q42, q43, q51, q52, q63, q79, q82, q89. PG pruning off/on comparison found 0 different digests (52 comparable pairs). Completeness requires a row count and a canonical SHA-256 of sorted, typed rows with multiplicity. This also compares empty results. Order-sensitive ties and correctness on other data require separate checks. Treat PostgreSQL numeric and SQL semantics as authoritative for the PostgreSQL path. Compare DuckDB performance only for a result-matched arm. Dialect-adjusted SQL, alternative plans and timeouts have separate labels.

## Qualified planner and reader improvements

The automatic count-existence rule and the complete-build pruning hint were tested separately. Each pair uses identical SQL and pinned input on one host. The count test uses the all-column SF1 replay pins. The bound test uses the three-table layout with a target of 10,000 rows per group and nested loops discouraged. Object requests include signed HEAD, range GET and whole GET. Bytes count object bodies. Catalog traffic is separate. Other local build and test work overlapped some trials, so use the timings as host-local observations. The request and byte counts were identical across repetitions within each arm.

| Shape and host | Alternating pairs | Median seconds, off → on | Object requests, off → on | Object bytes, off → on |
|---|---:|---:|---:|---:|
| Count existence, fork | 5 | 9.214 → 0.048 | 4,186 → 38 | 21,032,541 → 323,285 |
| Count existence, stock PG19 | 3 | 4.917 → 0.047 | 4,186 → 38 | 21,032,541 → 323,285 |
| Complete build bound, fork | 5 | 2.210 → 1.134 | 1,544 → 885 | 29,225,376 → 16,517,794 |

For q45, every timed execution returned the same one-row typed result. PostgreSQL chose a hash semi join. The fork recorded 245 fewer physical rescan callbacks. The retained one-row InitPlan checks the original aggregate and comparison privileges. The signed managed-cut control preserved the committed local overlay and duplicate keys. The signed Python-driven kernel fixture produced the same rows with event capture enabled and disabled. [q45 trials and digests](fixtures/tpcds-hotspots/count-existence.json) · [Planner and event contract](../19-query-shape-taxonomy-and-cost-model.md#count-existence-planning-and-telemetry)

For q35, every execution returned exactly 16752.74. Across its scan nodes PostgreSQL examined 308 row groups and pruned 6 with the hint off and 138 with it on. A separate signed disjoint-key fixture forced the guard to retry the pinned probe and verified that PostgreSQL executed its grouped sibling. The earlier all-column late-arrival case still describes a separate geometry. These tests qualify the measured SF1 layouts. Costed alternatives for q28 and q98, join pruning across a complete managed overlay, and SF10 remain open. [q35 trials and pins](fixtures/tpcds-hotspots/guarded-join-bound.json) · [Physical tile selection](02d-embedded-published-reader.md#physical-tile-selection)

## FDW costing experiment

An experimental FDW cost charged a repeatable first data access and priced
local qualification and decode on unfiltered input rows. Planning used
local statistics. The candidate reused the existing page-equivalent estimate
and charged no new catalog I/O. PostgreSQL's normal nested-loop coster applied
the same foreign path cost to extra passes. The comparison left
`enable_nestloop` on for both ordinary arms. A separate control discouraged
loops to test alternative plans. The experimental path was not retained.

For reproduction, the candidate sets startup to the trial opening charge
plus the startup cost of base restrictions and of the target expression.
Run cost is `10 × relpages + max(input_rows, output_rows) ×
(cpu_tuple_cost + local_qual_per_row) + output_rows × target_per_row`.
The timed opening charge was 100 PostgreSQL cost units. The plan sensitivity
test also tried 500, 2,000, 10,000 and 50,000. PostgreSQL's existing ANALYZE and
the same signed SF1 Iceberg fixture supplied estimates and data. Report
ANALYZE time separately from query execution when evaluating any sampling
change.

The candidate was slower on q98. In three alternating pairs, the median
rose from 54.588 s to 91.990 s, requests from 37,897 to 46,277 and
object bytes from 164,588,878 to 537,484,744. Every execution returned
the same typed result. The candidate reduced FDW rescan callbacks from
4,074 to 1,052, but 526 passes reached the large web-sales input. A lower
rescan count can therefore increase both requests and bytes. q28 kept
four nested loops and both runs hit the 32-second cap. Increasing the
opening charge alone still left four loops on q28 at the tested settings.
[Runtime and plan-census receipts](fixtures/tpcds-hotspots/fdw-scan-cost.json)

q98 improved under ordinary costing when PostgreSQL had a larger ANALYZE
sample. An independently initialized cluster at the default target of 100
took 72.205 s with 37,897 requests and 4,074 FDW rescan callbacks. At
target 1,000, two fresh clusters completed in 1.351 s and 1.556 s with
962 requests and zero callbacks. Applying the higher target only while analyzing
`web_sales` and `web_returns` gave 1.619 s and 962 requests in another fresh
cluster. All results matched the same typed digest. The resulting plan
kept one nested loop over a small materialized input and scanned each
foreign node once. On this fixture, analyzing all 24 tables took 7.175 s at
target 100, 38.653–41.950 s at target 1,000 and 23.428 s when only the two fact
tables used the higher target. These are local observations with concurrent
background work. The repeatable request reduction justifies testing
targeted sampling on additional pins and query families before changing
ANALYZE defaults.

A separate q28 control raised the target to 1,000 for the date dimension and
three fact inputs. Ordinary planning still hit the 32-second cap. With nested
loops discouraged on that same sample, the query completed in 4.666 s with
3,691 requests and matched the archived complete PostgreSQL result.
[Sampling and execution receipts](fixtures/tpcds-hotspots/fdw-scan-cost.json)

The next planner experiment should address cardinality before trying a new
remote-cost coefficient. For the anti join, test whether the build/probe key
overlap and the join inputs after local predicates explain the survivor
error. For the composite fact join, compare independent equality
selectivities with measured joint key overlap and filtered input sizes.
Compare calibrated estimates with ordinary PostgreSQL plans using held-out
query families. Keep join evaluation, authorization and exact residuals in
the PostgreSQL adapter. Transfer the selected scan geometry to the
reader through the existing scoped interface. [Optional row and loop diagnostics](../19-query-shape-taxonomy-and-cost-model.md#join-and-scan-row-estimate-diagnostics)

## Measurement and planner contracts

The replay used PostgreSQL 20devel with the research reader, DuckDB 1.4.4 with one thread, 24 pinned Iceberg v2 tables exported from an independently generated SF1 database, one Snappy Parquet file per table, and a target of 16,384 rows per group. Both engines read the same data through a signed loopback object service. PostgreSQL resolves immutable pins through REST. DuckDB starts at the pinned metadata. The harness disables reader caches, uses AUTO windows, one file-open slot, 64 MB PostgreSQL work memory, no JIT or gather workers, and a 512 MB DuckDB memory limit. It enables reader telemetry and checks successful PostgreSQL origin GETs and bytes against the independent wire recorder. Reader counters exclude HEAD. Archive wire counters distinguish HEAD, whole GET, range GET and catalog traffic. Timeouts preserve wire observations and omit completion telemetry.

Use `plans/queryN.json` in the archive for original DuckDB EXPLAIN and all four PostgreSQL plans. The PostgreSQL baseline (`off`) enables aggregate pull-up and usual join methods and disables join-key pruning. `on` enables that pruning, `no_pullup` disables the logical rewrite, and `no_nest` discourages nested loops. The latter controls each start at the baseline. The archive also contains per-wave run manifests, source and pin hashes, query SQL hashes, PostgreSQL ANALYZE plans for targeted controls, the replay driver and raw JSONL attempts with per-table wire and nested per-scan events. To validate the CSV ranks, query identities, full matrix, cost counters and receipt counts, run the archived `check.py /path/to/checkout`. To inspect a plan, run `unzip -p explain-and-runtime.zip plans/query98.json`. To reproduce a wave, pass its query IDs, arms, cap, matching database and installed PostgreSQL prefix to the archived `replay.py --help` interface from this checkout.

Keep legality, costing and read execution independently testable. PostgreSQL owns equivalence proofs, security barriers, row visibility, snapshot/parameter lifetimes and final result semantics. Where PG can enumerate an equivalent path, supply costs for first access, rescans, materializing a build, spill, projection and conservative overlap. Calibrate with scan invocation and row-count errors. Use the same portable Anvai Lake reader decision for Iceberg file/group selection and range scheduling in FDW, managed published reads, embedded Python and ProximaDB. Managed-overlay parity, concurrent budgets and external-engine bindings need their own tests. These FDW measurements qualify no production override or SF10 threshold. [Shared kernel selection contract](02d-embedded-published-reader.md#physical-tile-selection) · [Query telemetry and implementation gates](../21-cache-performance-plan.md)

For training, attach the plan fingerprint, join type, estimated and actual rows per invocation, loops, build readiness, groups examined/pruned, separate request kinds, wire bytes, spill, elapsed time, completion and typed-result disposition to the measured action. Keep stable numeric dimensions in typed fields and version-specific operator or per-scan details in the nested event. Mark canceled latency right-censored and spend as observed-to-cancel. Exclude mismatched results from performance rewards. Train and validate across layouts, scales and query families with held-out pins. A file number or benchmark literal must never select a kernel or a PostgreSQL rewrite.

## Ranked workload coverage of managed projection

The DS3 AUTO cohort has 98 completed queries. The union of its separate top
20 by latency, object requests and response bytes contains 31 query files.
They account for 84.6% of completed statement-seconds, 84.7% of requests
and 80.3% of bytes. We used the same 31 SQL files for both live scale
inventories. SF10 tests coverage of those shapes and has no
independently measured rank in this comparison. Five historical timeouts
form a separate watchlist. [Cohort ranks](fixtures/tpcds-hotspots/sweeps.csv)

For every query, the fixture checks the original SQL hash against the signed
SF1 replay, records the foreign scans in its archived FDW plan, and obtains
a new plain PostgreSQL EXPLAIN with locally enrolled managed relations. The
new plans use serial execution and recorded statistics on fresh local
relations. The fixture checks the running module against the #270 qualification
build. These plans describe its choices under those settings. The
archived replay and the ranking came from separate runs. Planning made
zero requests to either configured adapter endpoint. Fixture setup used
Lakekeeper to discover the pins. [Screen fixture](../../../src/test/lakehouse/fixtures/ranked-managed-projection.py)

| Planner result for the 31 ranked files | Latency top 20 | Request top 20 | Byte top 20 | Distinct query files in the union |
|---|---:|---:|---:|---|
| At least one fact-scan projection candidate | 1 | 0 | 3 | q9, q31, q48 |
| Candidates on dimensions only | 12 | 13 | 6 | q7, q13, q24, q25, q28, q30, q35, q45, q52, q58, q72, q82, q83, q95 |
| Planned without a projection candidate | 7 | 7 | 7 | q4, q5, q18, q50, q68, q79, q81, q84, q98, q99 |
| Missing inventory table | 0 | 0 | 4 | q23, q42, q43, q86 |

Both catalogs supplied the same 22 table names, with independent UUIDs and
pins per scale. All were Iceberg v2. Neither catalog supplied `inventory`
or `ship_mode`. Of the five historical timeouts, q14, q15, q54 and q89
planned with dimension candidates only. q76 requires `inventory`. The
planner produced matching plan shapes at the two scales. Each scale has 49
candidate scan nodes among the ranked completions and another 19 among the
watchlist. The fact candidates are 15 `store_sales` nodes in q9 (one or two
of 23 columns), six in q31 (four columns), and four in q48 (three columns).
These counts identify plan nodes. At execution a branch can run zero or
multiple times. [SF1 screen](fixtures/tpcds-hotspots/managed-projection-screen-sf1.json) · [SF1 full plans](fixtures/tpcds-hotspots/managed-projection-screen-sf1.plans.zip) · [SF10 screen](fixtures/tpcds-hotspots/managed-projection-screen-sf10.json) · [SF10 full plans](fixtures/tpcds-hotspots/managed-projection-screen-sf10.plans.zip)

The managed optimization originally required a certified v3 cut, so none
of these original v2 pins qualified for narrowing under #270. Converting a
table to v3 alone would also be insufficient for most candidate relations.
Four of the five candidate relations carry user fields outside the current
scoped v3 profile. For example, the 23-column `store_sales` schema includes
12 decimal fields and `date_dim` includes a date. Only `reason` has a
compatible set of types across its full descriptor. The scoped v3 reader currently validates the
complete user schema against its supported field types before opening the
file. [Kernel schema admission](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_binding.rs) · [Managed cut contract](03-managed-visibility.md#column-projection-on-a-certified-cut)

The screen prioritized stable v2 footer validation and a repeated
`store_sales` scan on the original pins. For the historical request top 20,
the screen found zero fact candidates. Keep join pruning and repeated-scan
costing on that track. Estimate a workload saving after qualifying the
affected scan and measuring its share of statement cost. [Join tile gates](08e-iceberg-join-tiles.md#implementation-and-promotion-order)

### Comparing the screened v2 queries

The [cohort fixture](../../../src/test/lakehouse/fixtures/ranked-managed-cohort.py)
takes the screened SQL hashes, table UUIDs and pins at one scale. It creates
foreign tables for every source and enrolls managed cuts for the relations
with candidates. Run it against two isolated fork clusters with distinct
module hashes. The strict and refined arms use the same mixed layout.
The all-foreign check runs on the refined build. A changed subplan list
between layouts excludes the query from timing comparisons.

Each arm runs the original SELECT once for typed rows and once under
EXPLAIN ANALYZE for plan observations. This accepts duplicate output labels.
Keep the two request traces separate. Compare a SHA-256 digest of type
OIDs and sorted rows, including duplicates. Check the managed plan shapes
against each other. The `qualified` flag requires three matching results
and an executed candidate for each screened relation on both managed builds.
A timeout, error, divergent managed plan or absent reference leaves the
query unqualified. Record the failing phase and SQLSTATE and keep going
with the next query. If EXPLAIN ANALYZE fails, the completed SELECT keeps
its timing, typed result digest, coverage and object trace. Preserve
mismatched digests from all arms and record `results_agree: false`.
A missing SELECT result leaves agreement unknown. SQL hashes, module
identity, pinned inputs and telemetry reconciliation remain mandatory
and a failed check aborts the run. A successful smoke run alone
establishes no scale improvement.

### Original q9 on a certified managed dimension

We ran the original q9 SQL with the same pinned v2 `store_sales` foreign
table on both builds. For `reason` we made one unpartitioned, delete-free
v3 copy per scale and compared that same copy on the #268 and #270 readers.
The fixture checks the complete copy in both directions with `EXCEPT ALL`.
At each scale the original all-FDW PostgreSQL reference and both mixed
executions returned exactly the same five typed NUMERIC values. SF1 had
35 rows in the copy and SF10 had 75. [Original query](../../../scripts/perf/tpcds/queries99/query9.sql) · [Runtime fixture](../../../src/test/lakehouse/fixtures/ranked-managed-runtime.py)

| Scale | Statement GETs, both builds | Statement response bytes, #268 → #270 | Parquet response bytes for `reason`, #268 → #270 | Statement bytes saved |
|---|---:|---:|---:|---:|
| SF1 | 896 | 58,441,418 → 58,440,878 | 1,085 → 545 | 540 |
| SF10 | 7,706 | 579,433,796 → 579,433,148 | 1,246 → 598 | 648 |

Each build issued three Parquet GETs for `reason` and zero statement HEADs.
The #270 executor applied one of its three columns and visited the only
row group. Ten of the 15 planned fact scans ran at each scale. The signed
`store_sales` trace matched across builds, including 890 GETs at SF1 and
7,700 at SF10. Executor attempt counts matched the observed object-store
requests. This comparison isolates dimension projection on the mixed layout.
It establishes no request-charge saving for q9 and supplies no paired latency
estimate. [SF1 runtime receipt](fixtures/tpcds-hotspots/managed-runtime-q9-sf1.json) · [SF10 runtime receipt](fixtures/tpcds-hotspots/managed-runtime-q9-sf10.json)

To replay, use the two Linux cluster installations described in the paired
latency fixture, with the current build on `PGPORT`. Pass the runtime
fixture `--scale`, `--before-port`, `--before-sha256`, `--module-sha256`,
and an `--output` path. For `--pins`, pass a JSON object mapping
`store_sales` and `reason` to the corresponding screen's snapshot IDs
as unquoted integers. [Cluster setup](08f-shadow-estimates.md#paired-managed-projection-latency)

### Original q31 on stable v2 managed cuts

The stable v2 path verifies the complete row schema in each existing Parquet
footer, then hands the selected fields to the same range scheduler the FDW
uses. The PostgreSQL adapter still admits the cut and retains all predicates
and aggregates, including the six DISTINCT states. This test compares the
#270 full-width managed reader and the new managed reader on the original
SF1 and SF10 Lakekeeper pins without rewriting the files. The managed
arms save their output from the analyzed execution in a temporary heap
table. The unwrapped original query on the PostgreSQL FDW provides the
typed result reference. Both managed arms use the same `budgeted` read-window
policy, one backend and a 900-second statement cap. [Admission contract](03-managed-visibility.md#column-projection-on-a-certified-cut) · [Runtime fixture](../../../src/test/lakehouse/fixtures/ranked-managed-v2-projection.py)

The fixture checks that all six planned fact scans execute once and the new
reader applies four of 23 columns on every scan. It reconciles signed storage
requests with the backend's telemetry and compares six NUMERIC averages and
twelve BIGINT counts exactly against the pinned FDW. Each scale uses its
own catalog UUID and snapshot from the ranked screen.

| Scale | Row-group visits in each arm | GETs, full width → projected | Object response bytes, full width → projected | Observed executor seconds |
|---|---:|---:|---:|---:|
| SF1 | 48 | 7,092 → 1,320 (−81.4%) | 692,523,792 → 102,742,848 (−85.2%) | 57.07 → 12.63 |
| SF10 | 438 | 65,586 → 11,880 (−81.9%) | 7,065,395,856 → 1,022,476,086 (−85.5%) | 635.48 → 129.13 |

Both builds pruned zero row groups and issued zero HEADs. The projected
managed reader matched the FDW's complete signed request fingerprint at
each scale. The recorded times are one serial execution per arm on a
signed loopback object-store proxy. They include the executor's temporary
result materialization and give no latency distribution. All six fact
scans still run. Sharing compatible repeated scans remains a separate
opportunity for reducing the cost of q31 and similar shapes.
[SF1 runtime receipt](fixtures/tpcds-hotspots/managed-runtime-q31-sf1.json) · [SF10 runtime receipt](fixtures/tpcds-hotspots/managed-runtime-q31-sf10.json) · [Repeat-scan costing](08e-iceberg-join-tiles.md#implementation-and-promotion-order)

Replay with the two Linux cluster installations described in the paired
latency spec. Use the candidate on `PGPORT` and pass `--scale`,
`--before-port`, `--before-sha256`, `--after-sha256`, and `--output` to
the runtime fixture. The fixture reads the retained snapshot IDs and
table UUIDs from the ranked screen receipts. [Cluster setup](08f-shadow-estimates.md#paired-managed-projection-latency)

## SF10 release sequence

**Amendment · 2026-12-13.** The [103-query audit](fixtures/sf10-gap/README.md)
uses `2c0981d5262`, before #313 (runtime bounds and validated reuse) and
#314 (instance ranges). It changes experiment priority. Existing result
rules above still apply. The 1.90× geometric mean compares 99 completed
timings, including 31 unequal digests. Neither the 68 matching pairs
nor a four-thread setting isolates an architectural penalty. No projected
seconds saved or completion count enters a release target from this screen.

```text
P0  pinned inputs + typed oracle + current build + complete plans
     |
     +-- PostgreSQL paths     P1 inner rescans      P6 CTE/temp controls
     +-- host -> Reader       P2 bounds x reuse     P5 catalog trace
     +-- host admission       P4 actual launches -> P3 width and I/O
     |
     v
matched workload, cost and concurrency gates -> 06m thread experiment
```

### P0 · rebuild the comparison first

1. Retain all 103 outcomes by SQL hash, ordinal, translation, table UUID,
   schema, snapshot, deletes and engine/package version. Start with q37
   and q77 (different cardinalities), then the 29 equal-count differences,
   DuckDB q42/q43/q69 instability and PG dynamic q82 timeout. Check native
   PG typed results, ties, ordering, NULLs, decimals, float semantics and
   division before comparing. For q37 and q77 add the [integer division
   control](fixtures/sf10-gap/README.md#integer-division-control) alongside
   the original DuckDB SQL. Require consistency across samples. Keep
   q9 and q94 as potential regressions to investigate and q3 as a matched
   control (2.383 s PG vs 1.931 s DuckDB-4 in this run).
2. Rebaseline the integration candidate with the original SQL and aligned
   settings. Alternate arms, fix CPU affinity/quota, total memory, scratch,
   origin, client, warmups and sample count. Separate client wall time,
   planning, executor, result drain and independent instrumented runs.
   Save full JSON plans with ANALYZE, BUFFERS, VERBOSE and SETTINGS,
   actual launches, per-worker loops, spill, cache tier, bytes and request
   classes. Isolate instance counters from other traffic. Use
   [08b](08b-io-cost.md) and report failures and insufficient samples.
3. Test P1 and P2 first on the same baseline. Collect P4, P5 and P6
   diagnostics in that pass. Hold runtime changes until their failure
   reproduces. Ship a planner change separately from a Reader change so
   each can be reverted and qualified independently.

The [SF10 division control](fixtures/sf10-gap/household-division.md)
reproduced both archived engine digests for q37 and q77 on regenerated
data. Integer division removed 322 extra DuckDB rows on q37 and four
on q77. Keep the original cohort and the pinned rerun requirement.
This local check used PostgreSQL heaps.

The [equal-count audit](fixtures/sf10-gap/equal-counts.md) compared
the other 29 pairs on regenerated SF10 inputs. Four matched by value
in order. Another 15 matched after converting decimals to binary64.
In the remaining ten, each unequal position differed by at most two
binary64 steps after conversion. DuckDB did not reproduce its archived
digest for q9 or q31. Keep the typed digest gate and check those two
on pinned inputs before attributing their historical differences.

The [DuckDB stability control](fixtures/sf10-gap/stability.md) found
variation only in the coefficient columns for q42 and q43 across
three original runs per query on regenerated SF10 data. For q69 two
rows tied at the limit and either could fill the last slot. Capture
every sample's rows on pinned inputs before attributing the historical
failures. Keep these three outside the timed comparison.

### P1 · cost the repeated inner in PostgreSQL

q15 contributes 183.093 s to the 605.770 s matched PG subset. Its
separate instrumented execution took 204.664 s. The archived scan records
cannot assign that difference or the time above scans to an aggregate.
Check actual inner Aggregate, Sort, Materialize and foreign scan loops
separately. q82 has a left join. Its recorded 16.513 s result differs
from DuckDB-4. Diagnose the dynamic timeout independently.

Compare existing [join guards](../../../src/backend/access/lakehouse/fdw_join_guard.c)
and [estimate diagnostics](08f-shadow-estimates.md) with a legal hash path
and a costed materialized inner. Check whether a subquery hides the base
relation from the guard. Use planner switches only to diagnose. Prefer
correcting estimates or path choice before plan finalization. Reject a
blanket post-planner wrapper around Aggregate, WindowAgg, Unique or SetOp.
[materialize_finished_plan](../../../src/backend/optimizer/plan/createplan.c)
moves InitPlans ahead of finalization. An empty `nestParams` alone cannot
prove parameter independence or safe evaluation frequency. A large
materialized inner can still cause a quadratic join or spill.

First reproduce repeated work, then require fewer inner executions and
lower end-to-end cost on eligible cases. Preserve correlated LATERAL and
changing parameters, volatile evaluation, outer NULL extension, duplicates,
LIMIT, cancellation and rescans. Retain ordinary paths when uncertain.
The [local controls](fixtures/sf10-gap/README.md#local-runtime-controls)
exercise both independent and dependent inputs.

A rewind of a materialized CTE can repeat a consumer's filter while
reusing the producer's rows. Track both the returned and filtered rows
per loop before attributing repeated work to the foreign scan.
[Filtered CTE control](fixtures/sf10-gap/README.md#filtered-cte-rescans)

*Subquery and append visibility fix:* `fdw_join_guard.c` inspected only bare
`RELOPT_BASEREL` / `RELOPT_JOINREL` lakehouse scans. Grouped subqueries (the
`this_year`/`last_year` and inlined `cs` shapes of `q15` and `q82`, and
`q68`) and flattened `UNION ALL` append parents hid the lakehouse scans below
them: a parent pulled up by `pull_up_simple_union_all` keeps
`rtekind = RTE_SUBQUERY` without a subroot, and its members belong to no
joinrel. A structural pass now follows `RTE_SUBQUERY` subroots and the
current root's append child links, depth-capped and skipping `RTE_CTE` since
`CteScan` materializes. Stable base-relation summaries are cached once per
planner root by direct range-table index, and a root with no lakehouse
relation is decided once and returns immediately; transient join-relation
views are derived from their current members (skipping `outer_join_rels`) so
GEQO trials never reuse stale joinrel state. Expression walks run only once a
lakehouse input is in the join; they follow actual planned dependencies on
both sides of the join (subqueries and nested child subroots with expanded
defaults, append members, `TABLESAMPLE` clauses, function/values/CTE RTEs
including ancestor CTEs via `ctelevelsup`/`cte_plan_ids`, explicit locking
row marks, restrictions and internal join clauses retained by the parent
planner, referenced `SubPlan` and `PARAM_EXEC` `InitPlan` producers, and the
join's own clauses), and any volatile function or explicit locking row mark
declines the guard. Single-key and partially-supplied multi-key parameterized index lookups on
non-lakehouse inner tables are preserved; mixed lakehouse+local inner
joinrels are exempted only when a semantically proven `<= 1`-row base outer
input (one-row `VALUES` without SRFs, `RESULT`, `LIMIT_OPTION_COUNT` `<= 1`
subquery, ungrouped SRF-free scalar aggregate subquery, or immediate
non-partial `UNIQUE`/`PRIMARY KEY` equality — never `reltuples <= 1`
statistics, `WITH TIES`, target-list SRFs, cross-type equalities, or
predicates whose collation disagrees with the index key's on equality)
joins a `NestPath` whose non-lakehouse inner child depends jointly on
parameters from both `outerrel` and the sibling inside `innerrel` (for
example, a two-key index lookup or a single index key parameterized by both
inputs). This keeps genuine semantic-singleton jointly-parameterized lookups
intact while refusing to exempt unbounded tables whose stale stats could
trigger remote rescans. Rule 2
fires on either side's estimated `rows > 100` or on the largest lakehouse row
estimate behind a subquery or append member; a direct bare input keeps the
threshold on its estimated rows. Rule 1 and Rule 2 therefore apply to
unmaterialized lakehouse subqueries and append parents on both fork and stock
PG19 (`fdw-nestloop-guard-check.py`, cases `4b`–`4aa`). The heap control demonstrates repeated inner loops. On the pinned SF10
q15 scoped FDW run, all three aggregates and all 24 foreign scan nodes
executed once. Four distinct scans of `store_sales` each returned 28,800,991
rows against an estimate of 1,000. The root recorded 3,429,538 temp blocks
written. Test authorized local estimates and spill costs before extending
the nested-loop guard. On the managed cut two seven-row materialized date
inputs each ran 27,690,393 times. Disabling nested loops diagnostically
removed both replays at identical per-table object traffic. Cost that
join shape separately from managed projection and pruning.
[Pinned q15 execution and scope](fixtures/sf10-gap/q15-current.md)

The [q82 plans](fixtures/sf10-gap/q82-current.md) on regenerated SF10
pins completed with both dynamic and recorded statistics. Neither used
nested loops. Both returned the same PostgreSQL digest. The dynamic
store aggregate produced 4,830,296 rows against an estimate of 41,244.
Check date join and group estimates with local statistics before
changing planner policy. The historical timeout remains unexplained.

The [staged q82 comparison](fixtures/sf10-gap/q82-statistics.md)
found little change after analyzing the date dimension alone. Adding
statistics on all six fact tables reduced the dynamic store group
estimate to 3,971 and 5,303 in two sequences. The actual count stayed
at 4,830,296. Check date coverage separately from ticket and item
distinct counts at the anti join before changing planner policy.

On the [shared SF10 pins](fixtures/sf10-gap/q82-distinct.md), refreshing
the store ticket and item counts on both sides changed the dynamic
store group estimate from 3,017 to 39,064. The actual count was
4,830,296. The upstream sales and date join estimate stayed fixed
within each statistics source. The [date coverage control][date-join]
found a large gap in sampled catalog sale dates. Check file coverage
before using a sample to estimate overlap.

[date-join]: fixtures/sf10-gap/date-coverage.md


The [scoped ANALYZE controls](fixtures/sf10-gap/pinned-plan-controls.md)
reduced q15 and held-out q35 spill and elapsed time. Median GETs rose on
q15 and fell on q35. The subsequent worker rotation measured 962, 1,926
and 2,165 median GETs on analyzed q15 at zero, one and two workers per Gather. On the managed face independent
inner joins now apply the certified projection at fixed row-group coverage.
Track the original q15 separately from the two-column controls.
[Paired qualification and worker measurements](fixtures/sf10-gap/managed-join-qualification.md) · [Semi-join attribution and default/off controls](fixtures/sf10-gap/managed-semi-qualification.md)

### P2 · qualify the shipped path across hosts

The [current SQL contract](../02-sql-surface.md#5-gucs) already enables
[completed build bounds](../../../src/backend/access/lakehouse/join_bound.c)
for eligible serial and parallel inner/semi hash joins including int4.
Start with q22 and q40 inventory plus q16 and q17 catalog_sales. Use
the [partial traffic ledger](fixtures/sf10-gap/diagnostics.md#completed-timing-passes-and-interrupted-proxy-pass--2026-12-13)
to choose controls. Then test q44, q21 and q61 after result checks.
The historical 334.4 s estimate includes every fact scan in a query
listing date_dim. Some may have no applicable predicate.

* Cross `lakehouse.join_key_pruning` off/on with validated data reuse
  off/on. For off disable `lakehouse.instance_cache` and set
  `lakehouse.cross_execution_cache=0` in every participant. Keep static
  pruning, metadata policy and statement cache fixed. Verify effective
  settings, owner and counters. Test cold and warm, including a fresh
  session on the same owner. Record eligibility or refusal, bound coverage,
  files/groups retained, decoded rows, validation traffic and origin bytes.
  A warm hit can hide a missed pruning opportunity.
* PostgreSQL owns proof of join semantics, build completion, parallel
  publication and rescan invalidation. The host passes sound typed bounds
  against a pinned field. Reader owns conservative file and row-group
  exclusion and validated range access. Preserve residual SQL and delete
  positions. Missing, stale or unsupported evidence retains candidates.
  Test sparse ranges, empty builds, NULLs, changed builds and skew.
* Replay equal physical inputs through the [Reader kit](reader-conformance.md)
  per supported host. Python and ProximaDB provide their own evidence or
  omit it. No PostgreSQL plan nodes cross the package boundary. Validate
  managed published data and unpublished overlays separately. A passing
  FDW test confers no new host capability.

### P4 before P3 · observe launches before adding parallelism

q41 planned three groups of three workers. One parallel-aware store_sales
scan recorded one loop and 28,800,991 rows. `workers` in the sweep stores
planned counts. Six occupied slots in a pool of eight would still leave
two. Capture overlapping Gather lifetimes, requested/launched workers,
other sessions, pool limits and leader participation on q41/q60/q79/q91.
Reproduce under idle and constrained pools before attributing starvation.

Keep [06m admission](06m-scan-helpers.md#safety-and-admission-gates).
Default four includes the leader and reserves one available CPU, so four
visible CPUs allow three participants per Gather. A plan with three
workers does not establish a four-CPU limit. Vary participant count,
server file-open credits and per-file prefetch independently, then test
concurrent statements. Report throughput, tail latency, memory, queue
time and request cost. Compare embedded with embedded and PostgreSQL with
PostgreSQL before spending a shared CPU budget on Rust threads.

### P5 and P6 · keep freshness and memory controls local

* **Catalog.** On all 102 comparable PG cases dynamic SQL loads equal
  dynamic EXPLAIN loads plus recorded SQL loads. The
  [generic-plan control](fixtures/sf10-gap/README.md#local-fdw-and-loopback-catalog-fixture)
  separates planning from execution. Trace dynamic statistics lookup
  (`fdw_stats.c`) and leader open (`fdw_exec.c`) by phase on q65/q70.
  Preserve execution authorization and ref resolution. Test prepared
  statement reuse after a commit, mapping change and revocation. Only
  coalesce a proven duplicate within an equivalent authorized scope.
* **Memory.** q99 took 30.005 s vs 2.935 s and has two CTE scans. Capture
  node temp blocks, sort methods, hash batches and peak memory before
  attributing the gap to spill. Compare session-local 4/16/64 MiB
  `work_mem` under a fixed host budget with a semantics-preserving plan
  alternative. Include simultaneous sessions and abort cleanup. A synthetic
  spill control alone cannot justify a server-wide default change.

### Sweep evidence contract · 2026-12-13

For P0–P2 use the [local controls and rerun instructions](fixtures/sf10-gap/diagnostics.md).
The runner owns attribution. PostgreSQL continues to choose legal plans
and Reader continues to consume only authorized, completed bounds.

* The [PG sweep](../../../scripts/perf/tpcds_sweep.py) and
  [DuckDB sweep](../../../scripts/perf/duckdb_tpcds.py) read each selected
  source once per invocation. `sql_sha256` identifies the UTF-8 statement
  after trimming surrounding whitespace and trailing semicolons. Preserve
  this source identity in CSV. DuckDB additionally records
  `executed_sql_sha256` in the query record after translation. Leave q37
  and q77 unchanged by default and supply the integer division control
  separately. The counted pass uses the same source and translation rules.
* Refuse conflicting SQL hashes or duplicate successful PG references.
  Legacy digests without a source hash remain usable for historical
  diagnostics and are listed in `pg_sql_unverified` in the DuckDB receipt.
  A digest match alone does not qualify them. For a mismatch, replay
  original SQL on PG and translated SQL on DuckDB. Only report normalized
  example rows when both engines reproduce their measured digests.
  Normalized examples may hide type differences. Retain typed digests.
* For a fresh plan inventory use `--pass plan --capture-plan` on
  [the PostgreSQL sweep](../../../scripts/perf/tpcds_sweep.py).
  Give one arm. Set the statistics source and declare the check
  separately, for example
  `--arm 'probe|lakehouse.stats_source=dynamic|source=dynamic'`.
  Check all 24 table bindings and snapshots before a full pass.
  The 22-table [fixture](../../../scripts/perf/tpcds/ddl.sql)
  lacks `inventory` and `ship_mode`.
  * Save verbose JSON with settings from the same metered EXPLAIN,
    once per statement in a new backend (`cold`) and once in a
    shared backend (`warm`). These labels describe connection reuse.
    They make no assertion about caches. No ANALYZE or second
    planning call is needed for capture. Keep all raw output private.
  * Pass the final receipt to
    [the index](../../../scripts/perf/sf10_shapes.py) with
    `--sweep` and either `--arm cold` or `--arm warm`. Use a separate
    index per arm. The `planning` field records the receipt digest
    and status. It includes features only for successful captures
    with matching SQL. Keep failures, missing queries and absent
    documents distinct. Check coverage explicitly before scheduling
    executions. Preserve per-query settings and planning ledgers in
    the source receipt. These plans supply no execution labels.
* `--capture-plan` on PG pair and diagnostic passes adds VERBOSE and
  SETTINGS to the existing separate ANALYZE with BUFFERS, saving the full
  JSON array in `analyze.document` on success. Keep the output private.
  Plans may contain SQL literals, object paths and settings. The default
  keeps only the summary. Never charge this instrumentation to the timed
  ledger. Missing plans and analysis errors prove neither zero launches
  nor zero loops. Use `Workers Launched` at each Gather independently.
  A sum across the tree cannot establish simultaneous CPU use.
* The [pruning and cache smoke](../../../scripts/perf/pruning_cache_probe.py)
  checks results, file coverage, worker launches and range validation.
  Retain a file with unknown manifest bounds. Do not hardcode the observed
  cold range count into the contract. Range geometry can evolve independently
  of SQL semantics.

### Rebaseline reports · 2026-12-13

Select one width for the entire [report](../../../scripts/perf/tpcds_rebaseline_report.py)
with `--duck-threads 4` or `--duck-threads 16`. Without a selection the
report chooses the highest available width above one once. A missing arm
stays absent. The one-thread comparison has its own eligibility check.

* Retain all PG query ordinals and individual arm times. Recompute agreement
  against the selected dynamic result. Require successful records, matching
  counts and digests and no conflicting source hashes for timing ratios,
  paired totals and ranked gaps. Zero-duration observations count toward
  coverage and have no ratio. A new attempt replaces an earlier result.
  Later request-only entries can supplement an existing record.
* `duck_timed_pairs` counts completed timing pairs. `duck_matching_pairs`
  counts the subset agreeing on results. Historical comparisons without
  both SQL hashes are diagnostic only. `duck_sql_unverified` identifies
  those ordinals and `duck_sql_conflicts` lists incompatible SQL among
  timed pairs. The recorded PG and single-thread DuckDB comparisons have
  independent lists under the `recorded_` and `duck_one_thread_` prefixes.
  Continue to check snapshot identity and SQL semantics
  independently before release claims.
* Execution requests and bytes are means per execution. Report leader and
  instance separately. The server totals already include the leader and
  can include unrelated traffic. Totals sum observed query means, including
  failed attempts where measured. A missing measurement remains unknown.
* For the [archived inputs](fixtures/sf10-gap/README.md#historical-inputs),
  both widths give 99 timed and 68 matching pairs, with all 99 SQL
  identities unverified. Matching geomeans are 1.970× at four threads and
  2.777× at sixteen. The top three matching gaps at four threads are q15,
  q99 and q22. q22 has 187 leader versus 672 instance requests.

## Superseded

2026-12-27 · The independent comparison previously matched 100 of 103
statements. Files 1, 33 and 85 had no complete native reference.

2026-12-26 · Every limited ordered result previously required
retaining all boundary peers. For files 1, 33 and 85 under the
full-key conditions above, replacing a tied row can only return
the same typed values. Expanding those ties would repeat an
expensive correlated aggregate without distinguishing any rows.

2026-12-17 · W6 confirmed promising single samples with five repeats. RULES §10 now caps a run at three timed samples per arm.

2026-12-13 · The earlier report ranked every completed pair, counted
multiple parallel scan loops as rescans and attributed equal plan shapes
solely to planning time. The archived mismatches and PostgreSQL's combined
participant loops make these inferences unsafe. Restrict the rescan label
to explicitly non-parallel-aware foreign scans with multiple loops in this
FDW. Record equal plan shape as an observation with timing cause unknown.

## Scoped reuse and layout experiments · 2026-12-13

Keep P0 as the common gate. These work items cross the Reader, SQL and
measurement boundaries. Land each independently. The order below is a
dependency order. A running sweep does not block offline design or replay.

| Item | Next experiment | Evidence needed to advance |
|---|---|---|
| W1 design | [Scoped instance admission](../23-reader-reuse.md#scoped-range-admission) and its denial cases | Confirm the provider can attest the required generation and object-wide grant. Keep the current path for every other profile. |
| W5 accounting | Count served bytes by source and validation requests before optimizing W1 | Compare signed provider traffic with backend and whole-instance deltas in serial and parallel runs. Then test W1 cold and warm on the same pinned q35 objects. |
| W2 writer | Test [05d precedence](05d-parquet-emission.md#policy) with conflicting session, table and remote settings | Compare the closed file vector for the same ordered input and boundaries across staged manual and worker publish, managed COW and both direct FDW paths. Verify rows, footer and spool high-water usage. |
| W3 scheduling | Compare serial and parallel plans for identical files, recording actual launches, pruned groups, rows decoded, validation waits and CPU | Split row groups only if measured idle participants account for the gap. Preserve absolute positions, delete semantics and a single CPU budget under [21a](21a-instance-ranges.md). |
| W4 layout | Repeat narrow catalog_sales, wide store_sales and inventory at one, three, eight and 55 files. Separate file-count, row-group and codec changes. | Match order, projection, encoding and snapshots where possible. Record warm and cold distributions, transfer cost, write cost and peak memory. Keep defaults pending a reproducible tradeoff. |
| W6 query work | Re-rank complete, result-matched pairs on the current build. Include q15, q82, q42, q43, q99 and q23 and coordinate with P2. | Report failures separately. Capture plans and origin bytes before and after each isolated change, then confirm promising single samples with three repeats ([RULES §10](../RULES.md#10-cloud-and-runtime-evidence)). Publish evidence or a reason for deferral for each of the top five. |

**Accounting contract.** The current sweep records the leader and server
separately. A server delta includes the leader and concurrent traffic.
Never add the two or assign another session's activity to a query. Use an
isolated run or query attribution. Keep billed provider attempts separate
from completed requests and logical demand. Preserve validation traffic,
including one-byte reads, in origin cost. A local hit incurs no provider
charge. Attribute delivered payload once to the serving tier. Promotion
and prefetch are physical work and do not count as a second delivery.
Use a versioned SQL surface alongside the existing composite types and
expose the breakdown in request JSON and the sweep CSV. Distinguish
`origin_bytes`, `cache_served_bytes`, hit counts by tier and configured
cache condition. Record unknown coverage as unavailable. A warm label
alone proves neither a hit nor the absence of origin traffic.

**Sweep accounting (2026-12-13).** In pair runs, pass `--cache-condition`
to label the declared preparation (cold, warm, disabled or the default
uncontrolled). Use separate runs if the arms need different labels.
`delivery_v1` in each plan and execution records server deltas.
The CSV's `origin_bytes`, `server_requests`, `cache_served_bytes` and
[delivery fields](../02-sql-surface.md#parquet-range-delivery-2026-12-13)
are execution means including warm-ups and failed attempts in that window.
`server_request_usd` estimates the separate EXPLAIN plus mean execution
from completed server origin operations, including validation. The existing
`request_usd`, `requests` and `object_bytes` stay backend-only. Neither
estimate is a bill. Missing, inaccessible or incompatible delivery data
leaves the new delivery columns empty. Require integer version 1.

The [loopback controls](fixtures/cache-delivery-v1.json) isolate Parquet
ranges with one-byte validations and no other one-byte reads. Reconcile
demand as transferred range bytes less those probes plus all three local
tiers. A cold scan can reuse an earlier extent during the same scan. A
repeat under pressure can fetch some or all payload again. Compare equal
projection and parallel settings, and keep the provider trace independent.

**Writer controls.** Manual and background publication must agree for the
same durable policy. A session SET alone is a negative control there.
Use the table option for a staged target and the explicit repair target
for [binpack](08-pinned-binpack.md). Verify candidate selection before
expecting a rewrite. A single oversize file needs a separate split policy.
Do not require an exact file count for arbitrary data at a soft byte target.
Test exact counts on aligned fixtures, and also record encoded group sizes,
compression, tail size and any hard ownership boundaries.

**Comparison controls.** A layout study using recorded statistics and
serial execution cannot establish a cause involving worker allocation.
Measure how much of each scan remains after file and row-group pruning.
Repeat with an identical key order and a pruning-off control. Run an
instance-only cache contrast alongside the all-tiers-disabled control.
Exclude cold-versus-warm differences from code speedup claims. Record the
tested revision from the running binary and the client harness separately.
