# 06d — Statistics, costing and native PostgreSQL paths

**Owners.** Module 06 owns PostgreSQL statistics integration, path
admission, estimates, and the FDW and managed adapters. Module 02 owns
the [physical batch input](02b-native-batch.md). Module 03 alone resolves
the [managed cut](03-managed-visibility.md#native-statement-cut-boundary).
Module 08 owns the [acceptance matrix](08c-query-qualification.md).

## Estimate input

Use a bounded, local planning interface. It returns unknown or an
estimate with provenance. An estimate never grants access, asserts
visibility, or certifies an exact result.

| Field group | Required semantics |
|---|---|
| Identity | Database and relation, binding incarnation, PG type and Iceberg field mapping, data route and selector. Exact source metrics carry table UUID, signed snapshot ID and schema/spec IDs. Current-head estimates carry freshness and known age. Tag policy-dependent data by scope. |
| Logical sizes | Unfiltered visible-row estimate, post-delete or overlay estimate where proven, output row estimate and width after the relevant qual/projection. Keep physical file rows separately. Missing data is unknown. |
| Physical work | Estimated metadata and data requests by kind, projected compressed bytes, delete work, decoded bytes, output conversions, worker count and maximum likely memory. Record whether work is upper-bounded, sampled or a calibrated heuristic. |
| Evidence | Producer (PG catalog, observation, sample), age or coverage, confidence, selection assumptions and compatible binding. A parameterized or generic plan has a separate selectivity and no unbound runtime predicate value. |

Use PostgreSQL statistics and selectivity functions first. Add a bounded
cached observation when it improves physical estimates. Exact-source
metrics describe that source. Old or unscoped data supplies an explicitly
conservative estimate or is ineligible. No provider calls, query-history
table joins, or privileged statistics exposure on the planning path.
EXPLAIN without ANALYZE and LIMIT 0 open no remote data or credentials.
Partition, snapshot, auth, schema and statistics changes can alter path
quality. Dependency/invalidation and execution re-admission remain
required even when a generic plan is reused.

Collect typed samples via explicit or scheduled bounded ANALYZE. The
current reservoir is uniform over a visited stream. Random task order
plus a prefix stop is clustered sampling across the table. Qualify an
inclusion-weighted or stratified alternative using uneven file sizes,
mixed partitions and skew. Keep size and sample on the same pin per
collection. Record sample coverage and stale or failed refresh. Explicit
collection can fail and retain the prior estimate with its age exposed.
Preserve PostgreSQL MCV, histograms and NDV where useful. File value
counts and sums of per-file distinct counts are bounds or physical counts,
not a table NDV. A CTE alias or a set of literals is not data provenance.
Let core propagate available CTE statistics before adding any derived
estimate that has defining-query identity and measured coverage.
[PostgreSQL statistics](https://www.postgresql.org/docs/current/planner-stats.html)

### Cardinality by access route

Identify Lakehouse through the registered FDW or TableAM and its
bound relation metadata. Use that identity to select a statistics and
I/O model. The storage format alone supplies no row multiplier.
Keep these estimates distinct.

| Layer | Estimation rule |
|---|---|
| Physical Iceberg input | Use compatible file counts, record counts and projected bytes. This describes work before applicable deletes, SQL visibility and residual filters. |
| Published FDW output | Use a local estimate for the bound table and selector. Estimate rows after deletes and the query's selectivity, with coverage and age. A broad fact scan may emit millions of rows while a selective input emits a handful. |
| Managed TableAM output | For a compatible cut, the logical input is the Iceberg live rows plus PostgreSQL-visible local rows absent from that base. Use provenance-backed summaries to approximate this at planning time. If coverage is missing, use a documented fallback and expose uncertainty. Resolve actual membership in execution and exclude rows already represented in the base. |
| CTE reference and join output | Start with the CTE producer's estimated output after its filters, grouping or unions. Apply each consumer's selectivity and estimate join-key NDV, skew and multiplicity from available statistics. The producer's source row count does not transfer to every consumer. |

The reviewed FDW has a sizing path and explicit ANALYZE. Its TableAM
counterpart, lakehouse_relation_estimate_size, currently returns zero
pages and tuples, and its sampling callbacks return no rows. Treat
managed estimates as an independent P1 deliverable. Prove the local
estimate and fallback through that seam before using managed join
results to calibrate the model.

### First estimate producer

Use the existing FDW ANALYZE path first. Publish observed live rows
when its authorized sample scan reaches EOF on every task. If the
sample stops at its budget, retain the physical record-count estimate
and label that coverage. A complete count and its sample come from
the same reader pin. The existing page-equivalent observation is
separate and still describes physical work.

The current budget counts live rows. Dense deletes can consume many
physical reads before that limit is reached. Physical task, byte and
time limits remain a separate acceptance gate. Planner reuse also
needs a way to distinguish snapshot and coverage freshness when the
binding changes.

| Alternative | Decision and rationale |
|---|---|
| Manifest totals alone | Keep them for sizing physical work or as a budget-limited fallback. Equal physical row counts can produce very different live inputs after deletes. Iceberg delete records do not generally map one-to-one to distinct deleted rows. |
| Always drain all data for exact statistics | Useful as a reference or explicit qualification run. A mostly cold large fact can turn ANALYZE into a full lake scan. Keep the normal collection budget. |
| Extrapolate from the observed task prefix | Wait for representative sampling. If the first file belongs to a partition with dense deletions, a prefix-derived estimate can undercount a mostly live table. Measure skew and request overhead when comparing inclusion-weighted sampling or a qualified sketch. |
| Refresh catalog statistics inside the planner | Keep the refresh in the maintenance or execution path. Plain planning should be independent of provider latency and authorization. |
| Reuse the FDW's estimate for managed TableAM | Share the estimate contract and fixtures. Give the managed route a local producer that accounts for the compatible base and uncovered PostgreSQL-visible overlay. A stale or differently scoped count needs a fallback. |

The first smoke compares a four-record pin with three live rows to a
1,500-record pin with 1,499 live rows. The smaller scan proves complete
coverage. The larger one exhausts the 1,200-live-row sampling budget.
Expect three planner rows for the former and a physical estimate of
1,500 for the latter. This qualifies a statistics input, then the
[default-plan join controls](08c-query-qualification.md#default-plan-join-controls)
measure whether that input improves path choices at scale.

Local candidate 1bbad70015d passed the smoke on both builds. The
complete case went from four estimated rows before the change to
three after it. Stock pins 8536490492526705859 and 7498311899855130076,
and fork pins 4002348627452407963 and 2234317373223386470, cover the
complete and budget-limited cases respectively. The existing
150,000-row sample fixture estimated 21,400 rows for its seven-value
selectivity case on the fork. These are cardinality and compatibility
receipts. Cost calibration and join qualification remain separate.

## Location of each optimization

| Seam | Choice |
|---|---|
| FDW base | GetForeignRelSize supplies rows/width inputs. GetForeignPaths offers ordinary and proven optional paths with startup, total, required_outer, pathkeys and parallel safety. GetForeignPlan carries projection, rechecks and a typed descriptor. Start with one unparameterized published path and compare against the existing row adapter. |
| Managed base | Keep the TableAM slot adapter and its cut first. Offer a narrowly admitted CustomPath/CustomScan through set_rel_pathlist_hook only if a slot-boundary measurement justifies it. Restrict it to the Lakehouse AM and known-safe SELECT shapes. Retain native alternatives. Hook chaining, parallel safety, EPQ/rowmarks, permissions, explain, mark/restore and rescan need explicit proof or a decline before choosing the path. |
| Upper operations | Use GetForeignUpperPaths for eligible single-FDW aggregate paths and an upper-path hook for a later narrowly eligible managed consumer. First candidate is mergeable integer COUNT on a safe input without residual semantics lost, including visibility and exact overflow handling. Native PostgreSQL finalizes. Keep COUNT metadata elision as a separately certified capability. |
| Joins and spill | Let PostgreSQL cost and execute native hash, merge and nested loop, memoization, aggregation and spill. Defer GetForeignJoinPaths and custom joins until one operator is a measured limit. Metadata-based partition alignment does not establish a colocated join, ordering, or compatible visibility. |
| Query-tree rewrites | Retain bounded q1/q6 matchers as isolated experiments with an off switch and fallback. Prefer costing alternative paths after statistics exist. A new rewrite records why the same SQL bags, NULL/cardinality/empty subquery behavior, execution multiplicities, volatility/error order, security barriers and parameter scopes are preserved. Never consult query IDs, TPC names or literals as optimizer enablement rules. |

Use securityQuals and established PostgreSQL restriction/recheck rules.
Never move an unproved expression across RLS/security barriers, outer
joins, target-list generators or a snapshot boundary. A proof-failure
declines before execution. Runtime errors on a chosen path never trigger a
silent retry against another cut. Serialize bounded descriptors and keep
plan ownership separate from executor-owned readers.
[FDW planning callbacks](https://www.postgresql.org/docs/current/fdw-planning.html)
[Custom path hooks](https://www.postgresql.org/docs/current/custom-scan-path.html)

## First cost model

Estimate startup from admission, first catalog or immutable metadata
work, first data/delete requests and first decoded batch. Estimate total
from that startup plus remaining request service, projected bytes divided
by effective throughput, delete application, decode/filter CPU, emitted
tuple conversion, and any local buffering. Estimate overlap only with
measured bounded concurrency. Add rescan costs from the path's parameter,
pin and cursor semantics. Charge native PostgreSQL operators once.
Calibrate these terms into PostgreSQL cost units for comparison, with
EXPLAIN fields for inputs, units, provenance, and decline reasons. Memory
and authorization are hard admission bounds.

Record object charges separately from PostgreSQL cost units. Calculate
billed requests, retrieval and egress bytes plus compute time against a
versioned deployment price profile. A lifecycle/object tier or shared
cache assumption changes the estimate. A technically equivalent path
that wins warm-only must also pass an explicit cold budget. Scan selectivity,
runtime and dollars can favor different paths. Prefer a bounded, inspectable
calibration and named alternatives. Keep service-specific pricing and
autoscaling downstream of the core evidence contract.

Expose the same physical estimate request for stock FDW, fork FDW and
the certified base of managed reads. Supply the relation binding and
authorized statistics provenance, read columns by field ID, admitted
predicate capabilities, execution demand and worker assumptions. The
response separates known bounds from guesses and can be unknown. The
PostgreSQL adapter combines a managed base estimate with a local overlay
estimate. It supplies costs to PostgreSQL and rechecks all runtime
authorization and snapshot obligations at reader admission. A compiled
selector consumes the same bounded fields only after the deterministic
alternative exists and wins a held-out shadow comparison.

Require a common test corpus for stock and fork FDW. A time-travel
selector from fork syntax and a stock table option resolving to the same
pin must produce the same physical read description after admission.
Managed consumers reuse that description for the Iceberg arm, with
additional cut and overlay checks. Unsupported TableAM path semantics
fall back to the normal TableAM path before execution chooses a cut.

### Join choice and CTE reuse

Give PostgreSQL differences that change the comparison. A nested loop
pays the inner rescan cost for each relevant outer row. A pinned FDW
rescan can reuse metadata and still reopen ranges or decode rows.
Materialize can read the origin once and serve the loop from a
tuplestore. A materialized CTE can also make the origin read a one-time
charge, while its consumers still pay CPU and possible temporary I/O
for every pass. A hash join pays build cost, memory and possible spill.
A merge join can win if its ordering is already available or cheap.

At the reviewed revision, PostgreSQL's cost_rescan has special costing
for CteScan, Material, Sort and Memoize. It uses first-scan costs as the
default for a ForeignScan or CustomScan. Supplying base path startup
and total does not install a separate rescan price. First qualify real
native alternatives and the estimates they already consume. A proposed
rescan API needs evidence of an important remaining error with those
alternatives. Do not add an Iceberg-specific join preference or alter
global join switches.

Treat CTE folding, materialization, and join choice as separate
decisions. Keep PostgreSQL's CTE semantics and user directives. Review
materializing once versus recalculating under selective consumer filters
with exact output and read/spill counts. Scope any later alternative
to eligible read-only shapes and cost it with the same controls.

Start by replaying the q9 projection-only and explicit materialization
controls. A proposed sharing descriptor must prove matching table
incarnation, pin or certified cut, schema, privileges and recheck scope.
It must preserve lazy branches, SQL errors, predicate and projection
semantics, and cancellation. Each consumer retains its own local quals.
Keep separate reads when the same statement may resolve different heads
or execute under different permission identities. No session-global
logical-result cache is needed to qualify this path.
[PostgreSQL join and rescan examples](https://www.postgresql.org/docs/current/using-explain.html)
[PostgreSQL CTE folding and reuse](https://www.postgresql.org/docs/current/queries-with.html)

## Independent acceptance

Use fake local estimates and duplicate bindings with different scopes.
Assert no provider calls during plain planning. Force cold/high-startup,
high-selectivity and generic-plan cases. Assert estimated work and path
admission, while allowing native PostgreSQL to choose legitimate join
variations. Then run the same SQL with each flag on/off at identical pins
and exact result bags. Compare measured requests and conversion work to
predictions. Use [P1](08c-query-qualification.md#milestone-gates) to gate
local cost changes and [P3/P4](08c-query-qualification.md#milestone-gates)
to gate cross-route and operator work.
