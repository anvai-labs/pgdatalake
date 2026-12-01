# 22 — Native PostgreSQL query execution over Iceberg

Reviewed merged `lakehouse-dev` at **0215c50672d** on 2026-12-01.
Earlier findings and candidate evidence retain their original revisions.
The implementation contracts are [batch and visibility](modules/02b-native-batch.md),
[planning, statistics and cost](modules/06d-native-planning.md), and
[qualification](modules/08c-query-qualification.md).

## Decision

Keep PostgreSQL in charge of plans, SQL semantics, permissions and
transaction visibility. Do file pruning, decoding, deletes and proven
batch operations next to the Parquet reader in the PostgreSQL backend.
Convert to slots at the boundary with the ordinary PostgreSQL executor.
Offer a bounded partial-aggregate path later if profiling shows that
eliminating slot traffic has material value. SQL joins, final aggregation,
parallel scheduling and spill remain with PostgreSQL until a measured
workload justifies replacing a specific operator. Object storage supplies
bytes. An Iceberg catalog resolves metadata and refs.

Use the stock FDW build for published data and the existing TableAM cut
for managed data. Share the predicate, batch and estimate contracts.
The managed route alone knows the PostgreSQL snapshot, visible capture
members and retained payloads. Qualify each optimization on each route.

| Execution surface | Owns | Interface to Lakehouse |
|---|---|---|
| Ordinary PostgreSQL | Native relation semantics, optimizer, joins, aggregation, spill and transaction snapshots | No Lakehouse scan or costing on plain heap inputs. A mixed heap/FDW join retains native planning and execution. |
| Published Iceberg FDW | PostgreSQL relation and permission binding, selector, scan and upper path callbacks, slot output and local rechecks | One authorized Iceberg input per admitted scan. Stock and fork build the shared FDW sources. The fork translates its time-travel syntax at the adapter. |
| Managed Iceberg cut | TableAM and PostgreSQL snapshot, proven base pin, retained membership and uncovered local rows, command visibility and rewind | The same authorized Iceberg reader consumes the certified base. The managed adapter supplies already admitted overlay batches and owns their lifetime. The cut remains one logical relation to PostgreSQL. |

The reader owns field-ID binding, object ranges, pruning, delete
application and admitted batch kernels. Its descriptors carry data and
capability evidence. PostgreSQL tree nodes, executor snapshots and policy
decisions stay in the adapter. A capability may evolve independently when
old descriptors retain their semantics and unsupported cases fall back
before output. Keep the existing C ABI until a measured consumer needs
Arrow C Data interoperability. Both interfaces can borrow in-process
buffers. An IPC or slot conversion has its own cost and lifetime.
[FDW callbacks](https://www.postgresql.org/docs/current/fdw-callbacks.html)
[TableAM interface](https://www.postgresql.org/docs/current/tableam.html)
[Arrow C Data interface](https://arrow.apache.org/docs/format/CDataInterface.html)

## What is in the tree

| Area | Working code or observed evidence | Gap |
|---|---|---|
| Published reads | FDW base and COUNT upper paths, projection and typed batches, delete-aware scan, file and row-group pruning, cache locality and explicit FDW ANALYZE. #97 adds sizing and canaries. #99 qualifies scoped catalog outcomes. | The executor still emits slots. Base cost is a pages/rows heuristic and COUNT uses a fixed estimate. The FDW registers no join path. |
| Managed reads | Demand-time compatible Iceberg pin, staged member visibility from the executor snapshot, retained read cut and slot output. CI contains RC and RR mixed-visibility scenarios. | No shared projected/filtered cut-batch contract for both arms. Managed COUNT has a restricted proof. Parallel scans, external observation leases and broader mutation cuts need their own qualification. |
| q1 and q6 | Bounded query-tree pullups live in managed_count.c. Retained timing notes cover different profiles and builds. q6 bare-FDW support is in b47a99417c6. | Preserve matched and declined semantics and test tails, cases where pullup loses and generic plans. |
| q4 | Pivot and CTE estimate code merged at 0215c50672d. The local plan-receipt correction records the observed join type. | Qualify exact bags and separate the effects of estimates, physical reads and materialization on the full template. |
| Stats and telemetry | Explicit sampling, counters and table/column collectors exist. #100 restores local serving estimates and abort cleanup. | Sampling remains bounded and clustered by task/prefix. Remote sizing is an explicit operator diagnostic. Collectors and provider billing have separate budgets. |
| Qualification | pinned_receipt.py verifies exact FDW pins and multiset digests. The checked-in TPC-DS and TPC-H SQL directories each hold queries 1–10. | A historical median, a provider test and an exact-pin SQL smoke have different evidence value. A full generated sweep, mixed managed-cut receipts and comparative tails are pending. |

The #102 candidate records a 370.1 s q4 median over three SF1 samples
at 4d8b467f27e on one storage-latency profile versus a reported
pre-fold timeout beyond 900 s. Its small SQL fixture asserts rewrite
admission, matching results with the flag off, mixed types and decline
cases. This is a useful experimental lead. The candidate enables the
pivot by default. Keep it opt-in pending a same-build, same-pin ablation
with exact result bags, NULL and duplicate-key controls, alternate
selectivity/layout and native spill. Three samples cannot establish
tail latency or a general rewrite policy.

The #100 foundation merged at d929bdfa9af. #106 at b48a2072ef4 is a
separate, green candidate for scan profiling and narrow projection. It
leaves the ordinary q9 plan unchanged while cutting remote work. The
predicate parity and batch branches below have separate local receipts.
Historical PR subjects and GitHub numbers can describe different changes.
Identify evidence by exact SHA.

## Required corrections before expanding the fast paths

1. **Preserve every PostgreSQL match.** The strict greater-than branch
   in rg_interval_satisfies returns “possible match” when max is *less*
   than the literal. It keeps [1,50] and drops [51,100] for a predicate
   greater than 60. The row mask has a separate defect. For a predicate
   greater than 1.5, PostgreSQL accepts NaN. The Rust row mask obtains no
   ordering from partial_cmp and drops it in the Gt arm. The finite
   upper bound of a file or row group also requires NaN coverage before
   ruling out this predicate. Local recheck cannot recover either loss.
   Three assertions failed in standalone replay of the merged comparator
   functions. See P0 candidate evidence below for subsequent live SQL qualification.
   Treat affected predicates as local until P0 passes. On the reviewed
   FDW build, setting lakehouse.rowgroup_pruning to off bypasses the
   translated predicate in all three stages. Qualify narrower fallback
   per type and operator before re-enabling.
   [PostgreSQL float ordering](https://www.postgresql.org/docs/current/datatype-numeric.html)
   [Iceberg metrics](https://iceberg.apache.org/spec/#data-file-fields)
   [Parquet column order](https://github.com/apache/parquet-format/blob/master/src/main/thrift/parquet.thrift)
2. **Replace literal-derived CTE NDV as a default planner input.**
   cte_stats_hook.c synthesizes pg_statistic tuples from literals in
   consumer quals. Two distinct constants in a query say nothing about
   the proportion of rows that match them. The collector also deduplicates
   across columns via a list with truncated by-value keys, and matches
   entries by name and attribute. Test skew, conflicting scopes,
   non-equality clauses and generic plans. Use core propagation and
   provenance-backed estimates first. Keep a separately switchable
   experimental heuristic only if it earns a measured benefit. Fix the
   fixture's plan receipt before promoting a q4 change.
3. **Cost startup and visibility explicitly.** A thousand tiny GETs and
   an exact same-pin cache hit can have similar row estimates and
   different latency. Size paths from local statistics. Re-authorize and
   resolve the cut at execution. Some current statistics sum *planned*
   files after pruning. Scope those observations to their predicate and
   coverage before feeding costs. Keep NDV, physical rows, visible rows,
   selectivity, object charges and proof of visibility distinct.
4. **Select new rewrites where cost inputs exist.** Preserve the bounded
   q1/q6 controls and prefer normal paths against a native baseline.
   Defer the q4 pivot, generic hashed EXPR SubPlans, a learned pre-planner
   selector and a separate execution engine. Telemetry export and full
   benchmark acquisition can proceed independently of correctness and cost.

## P0 candidate evidence

Local commit 2a94b9ef02f fixes strict row-group comparison and keeps
floating comparisons with PostgreSQL across all reader layers. Three
real Rust regressions failed before the change. The exact-pin FDW test
returned [20,20,30] for both integer queries and [10,20] for both
floating queries with pruning on and off. Stock PG19 used pin
7163164550646406299. The assertion-enabled fork used pin
8526382102533452060. The candidate passed 180 Rust tests, 243 upstream
regression subtests and 12 Lakehouse subtests. One manual Rust benchmark
was ignored.

Local commit a9afddc19bc records q4 CTE estimates and join nodes from
EXPLAIN JSON. Both settings returned 250 for the synthetic fixture.
The default run saw a hash join with the hook on and a nested loop with
the hook off. With hash and merge disabled, both used nested loops.
The CTE estimates were [75,75] with the hook on and [1,1] with it off in
both runs. Each reference had 50 matching rows in the 150-row fixture.
The forced nested-loop run exercises receipt reporting. Production plan
choice needs the [default-plan join controls](modules/08c-query-qualification.md#default-plan-join-controls).
Timing and production selectivity remain open.

## Thought experiments and placement

### Alternatives

| Alternative | Useful case and failure mode | Decision |
|---|---|---|
| Bounded reader improvements behind the ordinary FDW and TableAM adapters | Narrow scans, correct may-match tests and cheap batches preserve native execution. They still repeat work when separate consumers request equivalent inputs. | Default foundation. Fix physical work before calibrating its cost. |
| PostgreSQL paths with Lakehouse estimates | A selective parameterized probe can beat scanning a large fact table. Many probes against cold origin storage can favor materialization or a hash join. A page-and-row heuristic obscures both outcomes. | Use existing FDW callbacks and the TableAM size/sampling seam. Add a narrow CustomPath for managed work only if native paths leave a measured opportunity. |
| Statement-local shared read with native consumers | Repeated scans at the same pin can amortize immutable I/O. Broadening projection or eagerly materializing for an unused branch can inflate startup, spill and authorization scope. | Use explicit SQL as the first oracle. Test a bounded, lazy candidate inside the extension only for equivalent inputs. Keep each consumer's own residuals and evaluation order. |
| Fused vector aggregate or separate SQL engine | A proven aggregate over broad batches may save slot conversions. A general engine would need compatible SQL, visibility, parameter and spill behavior across mixed PostgreSQL and Lakehouse inputs. | Consider one measured upper operation after the shared scan boundary. Keep arbitrary SQL in PostgreSQL. |
| Core optimizer changes, query hints or model-directed rewrites | A global rule might improve one benchmark while degrading heap-only plans or selective joins. A learned selector cannot create an absent plan or establish semantic equivalence. | Keep provider policy in the add-on. Revisit a narrowly generic upstream API only when a measured gap survives current hooks. Evaluate ONNX offline after an inspectable cost model. |

Upstream master's `pg_plan_advice` can help run counterfactual plans on
supported builds. The advice mechanism can reproduce a plan choice but
does not make an unavailable Lakehouse scan alternative eligible. Use it
as an optional experiment control. Stock FDW compatibility and serving
path choice stay independent of it.
[Upstream plan advice design](https://github.com/postgres/postgres/blob/93f5e9d405f/contrib/pg_plan_advice/README)

### Counterfactuals to test

| Workload | Choice and tradeoff |
|---|---|
| Selective predicate on a wide fact table with LIMIT 5 | Prefer low startup, projected chunks, safe pruning and pull-based batches. Eagerly reading footers can cost more than streaming five rows. Measure requests and bytes to first row and to completion. |
| Hot dimension joins a cold fact table | Let PostgreSQL cost a hash or parameterized path. Opening the remote scan per key makes startup proportional to probes. Reuse the admitted pin and measure rescans before offering a parameterized path. |
| q4 references share two facts | Measure CTE output estimates, input passes and temp spill independently. Identical reads can save I/O with statement-local sharing. Consumer-specific filters can make separate scans cheaper. Sharing must respect scope, pin, projection and memory limits. |
| Fact split across Iceberg and staged rows during publication | A member that publishes midway belongs to exactly one arm of the already chosen cut. Combine aggregate partials only when both arms use that cut and the same SQL semantics. Compare against a heap oracle at the same logical snapshot. |
| Metadata-only COUNT on a delete-bearing snapshot | Physical counts certify a result only with complete coverage and an applicable-delete proof. Price and run the same-cut live-row count when the proof declines. |
| Analytics across tables with independent Iceberg commits | Record a pin or cut per table instance. One PostgreSQL snapshot can govern local overlays. An atomic cross-table Iceberg snapshot requires a separate catalog guarantee. |
| Ten q9 fact scans at one exact pin | One dataserver3 sample per variant returned digest `c46fa1f58533`. Original: 59,043 ranges, 1,178,775,890 bytes, 816.427 s. Same plan and SQL with the projection fix: 4,628 ranges, 85,781,225 bytes, 68.364 s. Explicit materialization: 929 ranges, 25,372,268 bytes, 24.365 s. The last variant changes scan count and read set together. The 44 s gap motivates an independent shared-read test, including temp spill and first-row latency. [Exact projection-fix revision](https://github.com/anvai-labs/pgdatalake/commit/b48a2072ef4336488d6ac90529bb723e2fcab560) |
| Two consumers with disjoint partitions and different projections | Each conventional scan can open one narrow range in its own partition. A union read that opens both partitions and decodes both measures can double the bytes, even while making fewer origin requests. Price consumer-specific pruning and requested columns before considering shared materialization. |
| Only one CASE arm runs or a cursor stops at its first row | An eager fused read can open a denied object or run an expression error earlier than the native branch. Keep the first candidate demand-driven. Reject any shape whose error, evaluation or authorization order cannot be preserved. |
| Same table UUID under two roles or two managed snapshots | An earlier managed cut may contain base `[10,20,20]` while a later cut also includes a staged `20`. Equal output schema and physical object paths establish neither equivalent permissions nor equivalent membership. Separate reservations and authorize each execution. Match managed cut identity and retained members before sharing any logical result. |

Use a simple comparison first. Shared execution wins when the estimated
network and decode work avoided exceeds materialization, rescans, spill
and extra startup. Apply bounded read-ahead and coalescing below that
choice, where the reader can trade request reduction for overfetch using
the same projection and authorization. Compare cold and validated warm
conditions with separate counters. Provider cost and latency can favor
different choices. [Physical read measurement](modules/08b-io-cost.md)

## Delivery order

```mermaid
flowchart LR
    P0["P0: predicate and abort parity"] --> P1["P1: local stats and path costs"]
    P0 --> P2["P2: shared typed batch contract"]
    P1 --> FDW["Published FDW path"]
    P2 --> FDW
    CUT["Certified TableAM cut"] --> P3["P3: mixed managed parity"]
    FDW --> P3
    P3 --> P4["P4: one costed upper path"]
    P4 --> P5["P5: measured expansion"]
```

1. **Parity and truthful receipts.** Land predicate safety and abort
   ownership. Capture q4 estimates, loops, spill, I/O and exact output
   independently of the proposed pivot.
2. **Local statistics and batch sources in parallel.** The planner owner
   takes estimate provenance and costing. The reader owner takes typed
   masks and lifetimes. Managed visibility supplies cut and rewind
   fixtures. Qualification develops the independent oracle and receipts.
3. **Integrate a costed stock FDW scan, then the managed cut consumer.**
   Prove safe fallback and parity on each route, including failure and
   negative isolation tests. Keep the chosen pin through rescans.
4. **Offer one upper operation.** Start with an exact integer aggregate
   shape whose conversion savings survive spill and concurrency. Use
   ordinary PostgreSQL execution as the control.
5. **Expand on evidence.** Require cross-profile replay before expanding
   rewrites, sharing or parallel execution. Keep stock and fork on shared
   source with independent integration tests.
