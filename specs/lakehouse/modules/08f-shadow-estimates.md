# Reusing PostgreSQL statistics and Lakehouse execution history

Fork 1.29 and stock PG19 FDW 1.1-fdw expose operator-invoked SQL diagnostics. The Anvai Lake core supplies the integer join estimator and the conditional full-pass I/O estimate. PostgreSQL supplies the caller's visible catalog statistics, build input and event history. These functions run on explicit demand. There is no serving planner hook in this slice.

| Evidence | Suitable use | Scope |
|---|---|---|
| pg_class, pg_statistic through pg_stats, and PostgreSQL extended statistics | Start with native size, frequency, histogram and within-table statistics. Explicit FDW ANALYZE populates the core catalogs. The shadow integer estimator consumes the current single-column sample. | Estimates are refreshed in place. A catalog row carries no Iceberg UUID/pin, parameter binding or execution history. |
| pg_stat_statements, when enabled | Prioritize recurring statements by calls and aggregate cost. Match the same database, user, normalized query and reporting interval, including top-level scope where known. Aggregate before joining to individual events to avoid multiplying costs. | Its plans column counts planning calls when planning tracking is on. Individual plan trees require a separate capture such as auto_explain logs. |
| lakehouse.query_stats.reader_event and separately captured EXPLAIN | Attribute selected node estimates, observed loops and rows, and storage counters to a completed execution. Compare estimates to demand actually served. | The fork's optional plan-row instrumentation in PR #152 adds the node array. An older event, a parallel record or a truncated node list yields no historical node rows. Stock users can pass a compatible exported event. |

A normalized query ID groups different literals and can span plan changes. Use it to find candidates. Before reusing a measurement, establish the authorized input, pin, exact predicates and bindings, projection, demand and physical read policy. The catalog's existing privilege and RLS checks apply through pg_stats. Query-event inspection requires access to the source event. [PostgreSQL planner statistics](https://www.postgresql.org/docs/19/planner-stats.html) · [pg_stat_statements](https://www.postgresql.org/docs/19/pgstatstatements.html) · [auto_explain](https://www.postgresql.org/docs/19/auto-explain.html) · [Plan-row instrumentation](https://github.com/anvai-labs/pgdatalake/pull/152)

## Grouped execution inputs

The offline [profiler](../../../scripts/perf/grouped_cte.py) accepts an
authorized saved EXPLAIN ANALYZE tree and the relation OID and attribute
number for the unfiltered key domain. The host must check access to the
saved plan, the scope of the ANALYZE sample and continued authorization
before calling `collect_history`. Supply matching visibility, coverage
and reader-profile identifiers. Include the exact predicates, bindings,
demand and immutable inputs in coverage. These identifiers record host
attestations. They confer no privileges and cannot establish freshness
from the catalogs alone.

Use only current, caller-visible non-inherited statistics on a plain
table or foreign table without children or active row security. Resolve
negative `n_distinct` against `reltuples`. Decline missing, nullable or
inconsistent observations. Require a complete simple grouped producer
and once-executed inner self-join consumers. Exclude LIMIT, rescans and
parallel consumers. Keep unread rows explicit in the
[portable calculation](06f-portable-planning.md#bounds-from-a-saved-grouped-execution).
Only counts cross that boundary.

The fork's current optional plan-row event omits grouped producers and
CTE scans. Stock FDW users also need a separate saved plan for this
experiment. Neither a normalized query ID nor the current event suffices.
No capture setting changes or additional ANALYZE runs are required to
replay already qualified inputs.

The [isolated capture experiment](fixtures/tpcds-hotspots/stock-grouped-capture.md)
uses transaction-local auto_explain on synthetic stock FDW calls.
Require exactly one matching notice when enabled and none when disabled.
A numeric event separates input rows, planned and observed groups,
per-consumer planned, passed and removed rows, and planned and observed
join rows. Keep complete inner equality with no residual distinct from
a final result after residuals. Require explicit host proof that the
entire join condition is equality on the unique key alone. A second
comparison can be part of the hash or merge condition without a
separate join filter. Only the controlled template or the certified
expression tree can establish that proof. Decline its absence.
For a complete binary equality join on
unique grouped keys, reject any observed count outside
`[max(0, left_passed + right_passed - groups), min(left_passed, right_passed)]`.
The grouped Python suites run together in the PR sentinel.
The receipt omits identifiers, plans,
bindings and keys. It cannot attest permission for another caller to
reuse the observation. Raw diagnostic messages can contain query text.
This test neither changes the production event schema nor enables capture
on a serving system.

The [scope control](../../../scripts/perf/grouped_scope.py) matches
visibility, reader profile, table identity, snapshot, exact template and
typed bindings before consuming a prior event. Equality class numbers
can repeat after a binding changes. Never use them for history lookup.
The synthetic host constructs SQL and its proof from the same operands
and maps reordered scans back to their producer outputs. It supplies
only counts and local class ordinals to the
[portable calculation](06f-portable-planning.md#strict-equality-filters-on-grouped-outputs).
Its fixed role and profile are valid only inside this isolated transaction.
A serving adapter would need fresh authorization, actual expression
identity, operator, type and collation checks and complete pin coverage
including deletes. No proof follows from matching SQL text alone.

The [test-only planner observer](../../../src/test/lakehouse/fixtures/grouped-proof.c)
emits local output and class ordinals for a narrow grouped shape.
The [paired fixture](../../../scripts/perf/grouped_tree.py) separately
checks single-pass execution, completed demand and binding of counters.
An unknown proof differs from a proved zero. Never treat missing counters
as zeros or a planner notice as authorization. The observer is loaded
only by the isolated test. A serving integration would need to keep the
proof in backend memory, avoid reparsing, revalidate the current execution
scope and respect the capture switch.

### Prepared grouped executions

The [prepared-plan fixture](../../../scripts/perf/grouped_prepared.py)
uses PG19 SQL PREPARE and EXECUTE. For two external int4 parameters the
test module appends a copyable integer list to `PlannedStmt.extension_state`.
It contains only two output ordinals and their two parameter numbers.
Both generic and custom plans defer comparison. Never put parameter
values, prior classifications or an authorization decision in the mark.

After the previous ExecutorStart hook succeeds, inspect only the current
execution's static, constant int4 parameters. Decline NULLs, missing
slots, mismatched types and lazy fetch or compilation hooks. Plain
EXPLAIN emits no bound observation. The host checks current authorization,
pin and exact typed bindings separately. The fixture compares the
executor's classes against the supplied values and admits only complete,
matched observations into its one-entry history. Never reuse a result
because a statement name, query identifier or class pair repeats.
See the [receipt](fixtures/tpcds-hotspots/stock-grouped-capture.md#prepared-executions-and-a-parameter-check).
This is a session-local test module with no serving hook registration.

The [guard experiment](fixtures/tpcds-hotspots/stock-grouped-guard.md)
keeps the planned output and slot ordinals and the safety verdict
inside the PostgreSQL fixture. Only the known synthetic producer can
receive that verdict. See the
[06f boundary](06f-portable-planning.md#necessary-parameter-equality-in-shadow).
The test runner applies an accepted condition to a copy of that same
template. Never transfer a verdict across real statements, pins, roles
or schema changes. The separate timing backend records planner calls,
thread CPU and wall time, cached ExecutorRun calls and wall time, generic
and custom uses, client time and origin I/O. Keep sample order and the
position of conflicts in this synthetic workload. Do not log real bindings
or infer the plan chosen from the number of planner calls.

### Held-out grouped consumer counts

The [PG19 control](../../../scripts/perf/grouped_selectivity.py) asks
whether a new pair of parameters can reuse two separate filter counts.
Only this synthetic host certifies that neither parameter affects the
materialized producer and that each complete unary filter depends on
just its own slot. A change to the sibling slot then leaves that
consumer's passing set unchanged. This is a separate experiment. The
full-binding rule for whole observations above still applies.

Use two executions in one prepared statement, transaction, role,
foreign relation, pinned snapshot and reader profile. Keep template,
alias, output and exact typed value fixed for the consumer being reused.
The relation OID identifies only the transaction-local fixture. Require
both scans to drain once, the same nonzero group count, a unique
non-null key, a strict key-only inner join and consistent counts across
aliases. Decline missing terms, partial passes, inconsistent evidence
and uncertified dependencies. A binding in the producer, an extra
predicate or a changed visibility scope invalidates this proof. This
fixture does not recognize arbitrary SQL.

For each pin, template and forced plan mode, train on the ordered pairs
(0, 1) and (1, 0). Freeze both observations and forecast (0, 0) and
(1, 1) before each EXECUTE. The arguments to the statement are reversed
and the middle slot is unused. Send only counts and fresh output and
equality ordinals to [06f](06f-portable-planning.md#strict-equality-filters-on-grouped-outputs).
Never feed back join labels. Verify both consumer counts and the sorted
result multiset against the native ungrouped source, one row per key.

[Isolated PG19 FDW observations](fixtures/tpcds-hotspots/stock-grouped-selectivity.json)
on 27 December 2026 used the build matching `e3035673f143`, dynamic
statistics after setup ANALYZE on pin 501, statement reuse, serial hash
joins, JIT off and 8 MiB work memory. Pin 502 replaced the data without
a second ANALYZE. Both forced generic and forced custom modes produced
the same counts. PostgreSQL planned 20 rows per consumer and one joined
row on all 24 holdouts. Both consumer forecasts matched on all 24.

| Outputs | Pin | Actual join rows in holdout order | Forecast in holdout order |
|---|---:|---:|---|
| Same, uniform | 501 | 2,048 / 2,048 | 2,048 / 2,048 |
| Same, uniform | 502 | 1,024 / 1,024 | 1,024 / 1,024 |
| Same, first 1,024 keys assigned to class 1 | 501 | 1,536 / 2,560 | 1,536 / 2,560 |
| Same, first 1,024 keys assigned to class 1 | 502 | 768 / 1,792 | 768 / 1,792 |
| Different | 501 | 32 / 32 | 0–64 each |
| Different | 502 | 32 / 0 | 0–64 each |

For the same output both training joins were empty. For different
outputs on 502 both holdouts had 1,024 and 64 surviving keys out of
4,096. Independence predicts 16 in both cases. Keep the interval until
there is joint evidence.

To reproduce, run `python3 -B scripts/perf/grouped_selectivity.py` in
the [disposable fixture environment](fixtures/tpcds-hotspots/stock-grouped-guard.md)
with auto_explain available. The TAP diagnostic records each EXECUTE.
Across 48 executions the loopback origin served 48 catalog GETs, 486
object GETs, zero HEAD or LIST requests and 1,524,764 object body bytes.
Setup separately used three catalog GETs and 14 object GETs for 35,643
object bytes. These counts describe unchanged queries. Even with
per-node timing off, auto_explain includes a statement duration in
each notice. The fixture discards it when extracting the plan. The
receipt contains no timings, cloud resource shape or rates. No speedup,
request savings or cost comparison follows.

### Joint membership control

The [paired scope control](fixtures/tpcds-hotspots/stock-grouped-joint.md)
adds a common key frame to the two independent observations above.
Only the fixture can certify the dense key positions and independent
unary predicates. Equal lengths, equal counts or repeated scan order
cannot establish key identity. A shorter mask cannot certify absence
beyond its coverage. Keep membership local to authorized execution and
discard it on scope change. Only numerical counts enter
[06f](06f-portable-planning.md#joint-evidence-on-a-common-subset).
The separate profile passes add object requests. Before any serving
proposal, prove capture during already required work, bounded memory
and lifetime, zero extra planning reads, and abstention when coverage
cannot distinguish the candidate costs.

The [PG19 pass observer](fixtures/tpcds-hotspots/stock-grouped-pass.md)
collects membership during two already required executions. It is an
isolated test module. The host consumes masks only after successful
execution and validates them against the complete consumer counts
before reuse. Disabled capture provides no masks. Four arms matched
on result multisets, plan signatures and statement request totals.
Capture added no origin requests in this fixture. Planner requests
already present in the control still count. A serving implementation
would need an independently verified key mapping, authorization and
pin rechecks, bounded accounting across concurrent statements, and
measured capture overhead.

### From scan evidence to repeated work

The [offline test](../../../src/backend/access/lakehouse/core/pgdatalake-core/tests/grouped_scan.rs)
combines the [v1 contract](06l-scan-controls.md#rust-evidence-v1)
and [cumulative work arithmetic](06o-portable-advice.md#cumulative-work-arithmetic)
without adding a dependency between those two crates. Accept only an
independently authorized, current, complete match. Keep exact observations
of physical request counts and fetched bytes in their own units. Preserve
observed zero. Retain bounds in the record and leave the corresponding
point estimates unknown. Decoded rows cannot establish decoded bytes or
inspected rows. Visible input rows cannot establish grouped output.

The host supplies the count of physical passes under stable repeat
conditions. Changing the number of consumers of a buffered result need
not change that count. Account separately for consumer work and spill.
The fixture's transaction-local binding checks protect the grouped
observations only. Neither these checks nor a matching query identifier
resolve a scan's inventory and visibility. The archived PG19 statement
totals include startup and remain outside the per-pass calculation.

## Shadow an integer equality join

For an unfiltered fact input with a built-in smallint, integer or bigint key, supply the complete authorized build keys after filtering. Duplicates contribute duplicate pairs. NULL keys do not match. An operator studying pinned inputs can issue the following in its authorized benchmark session.

```sql
SELECT lakehouse.shadow_integer_join_rows(
    'bench.store_sales', 'ss_sold_date_sk',
    ARRAY(SELECT d_date_sk::bigint FROM bench.date_dim
          WHERE d_year = 1999 AND d_moy = 4));
```

Acquiring build keys can read remote objects. During qualification, acquire each domain once outside planning, reuse it where its scope agrees, and measure this cost separately. The estimator itself reads local catalogs. Only an eligible plain base input is modeled. The SQL adapter declines active RLS, hidden statistics, inheritance parents and unsupported types. For this diagnostic the operator must establish the correct binding and scope for the analyzed relation. No pruning or planner decision can use its result as proof.

The Rust estimator accounts for frequent keys explicitly and distributes the remaining mass across equal-depth histogram bins. Within each bin it assumes a uniform density among integer positions after removing common keys. Sparse keys and skew across files can violate that assumption. The SQL path limits the domain to 4,096 entries, including duplicates and NULLs. The estimator returns SQL NULL when it lacks support, including an unrepresented key outside the histogram or a sample whose mass is already accounted for. A missing sample differs from a measured empty build. The JSON adapter bounds its input to 1 MiB. Array acquisition, SQL construction and parsing are diagnostic costs. Rust callers with the `host-integration` feature can use the same typed inputs directly. [Integer estimator](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/join_estimate.rs)

### Complete fact frequencies for a filtered integer join

When a calendar spans many years and sales cover only a few, the
fraction of calendar rows selected can be a poor estimate of the
fraction of sales selected. Use a complete frequency table for the
fact key where available. Count each occurrence of a filtered build
key at its actual fact frequency. A missing key contributes zero only
under the completeness assumption.

```sql
SELECT lakehouse.shadow_integer_join_sample(
    '{"fact_rows":100,"complete_counts":[[4,30],[7,60],[null,10]],
      "build_keys":[4,4,9,null]}');
-- 60 pairs
```

The caller supplies an independent integer row total and at most
10,001 distinct key and positive count pairs. Include the NULL group
when present. The total and counts must fit unsigned 64 bits. Supply
all filtered build keys, at most 4,096 including duplicates and NULLs.
Empty arrays are valid for empty inputs. The Rust type
`IntegerJoinCounts` sums in u128 before conversion to SQL float8,
which can round large results. Duplicate fact groups, a total mismatch
or an exceeded bound yield no estimate. The diagnostic now rejects
unknown JSON fields in either format to prevent mixing complete counts
with sample evidence. The catalog wrapper still uses sample statistics.

For the [composite check](08d-join-cardinality.md#gate-2-shadow)
the same diagnostic also accepts two frequency tables.

```json
{"left":{"rows":4,"groups":[[[1,2],3],[null,1]]},
 "right":{"rows":2,"groups":[[[1,2],2]]}}
```

The six pairs come from three copies times two. Each side has
its own unsigned 64-bit row total and at most 10,001 groups.
Use a pair of signed 64-bit integers or one pooled NULL key for
any row with a NULL component. The same positivity, uniqueness
and row accounting checks apply on each side. Do not mix formats.

Collect both inputs outside planning. Match the authorized query scope,
table UUIDs, pins, schema and field IDs, filters, deletes and visibility.
The function reads only its arguments. Matching totals cannot detect
stale keys, swapped counts or an incomplete build. Never substitute a
sample or treat this result as proof for pruning. A complete refresh can
require reading the entire key column. Measure refresh work and reuse
before considering a planner change.

#### SF10 check

On the [saved sales inputs](fixtures/sf10-gap/date-coverage.md), all
42 results matched the recorded SQL joins, including three zeros.
This checks arithmetic on those snapshots. The annual and monthly
predicates overlap. This is neither a holdout nor a runtime comparison.

To replay with psycopg2 and the rebuilt extension installed in the
connected database, run from the repository root.

```python
import json
import zipfile
import psycopg2

gap = "specs/lakehouse/modules/fixtures/sf10-gap"
with zipfile.ZipFile(gap + "/date-coverage.zip") as archive:
    data = json.loads(archive.read("receipt.json"))
with psycopg2.connect("") as db, db.cursor() as cur:
    for table, fact in data["facts"].items():
        for year, month in [(1995, 0)] + [(1998, i) for i in range(13)]:
            keys = [k for k, y, m in data["dates"]["rows"]
                    if year == y and month in (0, m)]
            rows = data["inputs"][table]["total-records"]
            payload = dict(fact_rows=rows,
                           complete_counts=fact["counts"]["rows"],
                           build_keys=keys)
            cur.execute("select lakehouse.shadow_integer_join_sample(%s)",
                        (json.dumps(payload),))
            actual = sum(n for y, m, n in fact["joined"]["rows"]
                         if year == y and month in (0, m))
            assert cur.fetchone()[0] == actual, (table, year, month)
```

### Repeated histogram bounds

PostgreSQL [collects integer histogram bounds](../../../src/backend/commands/analyze.c)
at evenly spaced positions in the ordered sample after removing the most
common values (MCVs). More than one position can hold the same integer.
Keep every interval, including repeated ones, and divide the remaining
non-NULL probability equally among them.

* Give an interval with equal endpoints its entire share at that key.
* For increasing endpoints use the left endpoint and exclude the right
  endpoint, except in the final interval by position. If the maximum is
  repeated, the preceding increasing interval excludes it.
* Exclude MCVs from the integer positions sharing each interval's mass.
  Add their recorded frequencies separately. Multiply by each build
  key's occurrence count, ignoring NULLs.

For example, after four MCVs account for 448 of 512 rows, bounds
`[4,4,4,4,8]` give four intervals of 16 rows each. The estimated
frequency of 4 is `3 × 16 + 16 / 5 = 51.2`. The complete key domain
recovers 512 rows. A sparse subset can still be inaccurate.

A nonempty histogram must be nondecreasing and span at least two
distinct values. Decline an MCV at a boundary because ANALYZE removes
it before picking bounds. Missing tail support still declines the whole
estimate, even when some build keys have frequencies. Never interpret
a decline as zero. Keep PostgreSQL's ordinary estimate when comparing
plans and report coverage alongside error on supported cases. This
diagnostic needs no extra sampling or data reads once statistics and
the complete build input are available. It does not change execution
or recommend a higher statistics target.

## Read historical plans and I/O

Where fork plan-row capture is installed and enabled, an authorized operator can inspect an actual event. Its actual_rows is a total across loops. The SQL helper divides it by actual_loops to make it comparable with PostgreSQL's per-loop estimate. A never-executed node gets NULL for observed rows per loop. Early stop and a suspended cursor can limit demand, so even accurate instrumentation may provide only a partial cardinality label.

```sql
SELECT e.captured_at, e.dbid, e.userid, e.queryid, p.*
FROM lakehouse.query_stats AS e
CROSS JOIN LATERAL lakehouse.shadow_plan_nodes(e.reader_event) AS p
WHERE e.captured_at >= current_timestamp - interval '1 day'
ORDER BY e.captured_at, p.node_id;
```

The full-pass I/O diagnostic consumes up to 64 distinct historical executions. The host supplies three exact, opaque scope identifiers for the target and for every sample. **Visibility** binds authorization and the visibility cut. **Coverage** binds the complete physical inputs including table UUIDs and pins, field IDs, predicates, parameter values, full demand and scan multiplicities. **Reader profile** binds the engine and provider, cache state, policy, settings and accounting units. Use canonical versioned identifiers. The function compares them and cannot establish their truth. A bare query event from these runs does not carry this complete binding.

```sql
SELECT * FROM lakehouse.shadow_full_pass_io(
  '{"target":{"visibility":"v1","coverage":"c1","reader_profile":"p1"},
    "samples":[{"scope":{"visibility":"v1","coverage":"c1","reader_profile":"p1"},
                "execution_id":"prior-1","completed_full_pass":true,
                "logical_requests":100,"body_bytes":204800}]}');
```

The example identifiers stand for caller-certified descriptors. Supply logical HEAD plus whole, range and stream operations and the corresponding object body bytes from the same measurement scope. Exclude canceled, partial and incompatible runs. Duplicate contributing execution IDs or inconsistent counters decline the estimate. Output consists of the matching sample count and two marginal upper medians. Each metric can come from a different run. Neither a provider bill, confidence bound, latency estimate nor enforceable spending limit follows from these medians. [I/O estimator](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_estimate.rs)

## Results and promotion gate

On the signed Lakekeeper/Garage SF1 and SF10 inputs, we ran fresh ANALYZE and estimated three join edges for each of q18 and q28 at each scale. Prior completed plan events supplied independent actual row counts. Of twelve cases, eight store-sales/returns edges produced estimates. Median multiplicative error on these eight was 1.026×, maximum 1.119×. Native PostgreSQL estimates from standalone EXPLAINs for the same pairs had median 27.75× error. All four catalog-sales edges declined. The original candidate had estimated zero for each of those nonempty joins. The FDW samples a bounded prefix of randomly ordered tasks. An individual sample can miss qualifying values on a clustered layout. The error figures cover one fresh initialization at each scale.

Estimating using supplied keys and plain EXPLAIN recorded zero backend origin operations. Acquiring four build domains cost 56 logical reads at each scale and about 0.94 MB. An actual probe can consider tapping an already-required authorized build. Separate ANALYZE and build acquisition costs matter when deciding whether to refresh frequently.

The chronological I/O replay used the earlier SF1 completions to estimate the later matched q18 and q28 hash controls. Estimates equaled 1,619 and 1,663 logical reads, respectively, and matched body bytes. For SF10 q28, the earlier hash control predicted 15,602 reads and 405,975,384 bytes for the later mixed plan **conditional on the same full-pass coverage**. All three comparisons had one contributing sample. They test repeatability under the supplied scope. The SQL function made no prediction of join order, runtime, or whether a future plan would in fact consume that scope. [All estimates, declines, pins and acquisition costs](fixtures/shadow-integer-join.json) · [Original plan and execution receipt](https://github.com/anvai-labs/pgdatalake/blob/10ffdb9f7ef348fe954d7f05293ec12e1da4a8d5/specs/lakehouse/modules/fixtures/tpcds-join-cardinality/scale-plan-replay.zip)

Before automatic plan selection, test file-stratified samples on the four declining edges, qualify sparse and duplicate-heavy domains on unseen layouts, and carry a locally verified field-ID/pin/visibility binding into planning. For I/O, predict actual demand and coverage before execution and validate against per-scan outcomes, including early stop and changed parameters. Then compare native cardinality-only, scan-cost-only and combined paths on the frozen cohorts. [Tiled join design and promotion gates](https://github.com/anvai-labs/pgdatalake/blob/10ffdb9f7ef348fe954d7f05293ec12e1da4a8d5/specs/lakehouse/modules/08e-iceberg-join-tiles.md)

## Forecasting a subset of files from one complete pass

The managed-cut qualification tests a narrower question. Given a complete pass
at a pinned snapshot, can we predict the physical cost of two unseen filters?
In this fixture each file has one integer identity partition value, all reads use
the same projection, and the query consumes every surviving row. The fixture
records GETs, HEADs and response bytes by file and separates shared metadata
requests. Before either filtered run, it selects the surviving files from the
Avro manifests and adds their recorded operations and bytes to the shared cost.
Compressed file size is recorded independently of bytes actually transferred.
The ordered results must match both the original pinned input and the v3 copy.
[Fixture and measurement method](02f-file-reader-dispatch.md#managed-slot-profile-at-fixed-object-coverage)

Both held-out filters matched in requests and bytes. All held-out runs issued
zero HEADs. These are signed object-store observations for the fixed read
policy, including shared metadata, with catalog REST traffic outside the meter.

| Scale | Files selected out of 22 | Selected file bytes | GETs forecast / observed | Response bytes forecast / observed |
|---|---:|---:|---:|---:|
| SF1 | 1 | 181,398 | 17 / 17 | 196,965 / 196,965 |
| SF1 | 5 | 857,252 | 58 / 58 | 872,843 / 872,843 |
| SF10 | 1 | 1,853,919 | 19 / 19 | 1,869,979 / 1,869,979 |
| SF10 | 5 | 8,761,525 | 83 / 83 | 8,779,089 / 8,779,089 |

Acquiring the manifests separately with the fixture helper cost 90 GETs and
2 HEADs per scale. Response bytes were 14,426 at SF1 and 14,520 at SF10.
The acquisition traffic is recorded separately from the filtered queries.
[SF1 plans, counters and samples](fixtures/managed-slot-profile-sf1.json) · [SF10 plans, counters and samples](fixtures/managed-slot-profile-sf10.json)

This experiment uses a disposable, single-spec, delete-free table. A serving
implementation needs an authorized local summary bound to the table UUID,
snapshot and visibility cut, schema and partition field IDs, projection and
reader policy. It must distinguish full consumption from LIMIT, early stop
and repeated scans. Reuse manifest work already required by a scan or refresh
the summary separately and account for its cost. With missing or stale
evidence, keep the ordinary native path. PostgreSQL can estimate relational
rows and groups from ANALYZE independently of this physical I/O estimate.
The portable reader can present expected operations and bytes to any host,
which can then price them for its deployment. This qualification exercises
the forecast outside the serving planner. The serving planner prices a managed
read, like a foreign one, with the shared read model
(`10·pages + 10·rows·cpu_operator_cost`; spec 22, "Read planning"), not with
this forecast.
[Shared read model](../../../src/backend/access/lakehouse/read_planning.c) · [Statistics sources](06d-planner-statistics-sources.md) · [Reader and host dependencies](02f-file-reader-dispatch.md#delivery-dependencies)

## Whole-file forecast and partial demand

The portable Rust `FilePassSummary` accepts a binding and a completed pass.
The caller supplies GETs, HEADs and origin response-body bytes for each file
in a stable ordered inventory, the shared metadata traffic, and totals counted
over the entire trace before attribution to files. Construction reconciles all three counters with checked
arithmetic. Each file needs an observed GET. A forecast over *k* selected
files visits O(*k*) entries and uses constant scratch space. The summary retains
three 64-bit counters per file. The caller budgets its inventory storage.
[Kernel API](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_estimate/file_pass.rs)

The host must establish current authorization and bind table UUID, snapshot,
visibility cut, projected fields, file order and schema/spec, within-file
coverage, cache state and read policy. It also certifies that selected files
use the same shared metadata traversal and that the observation contains the
complete successful GET/HEAD traffic. Select distinct ordinals in ascending
order. Missing or mismatched scope, repeated or unknown ordinals, empty
selection, partial or unknown demand, and unaccounted traffic require the
ordinary costing path. A scope match alone cannot establish a grant or
authorize pruning. Prices and latency weights are downstream inputs.

The scale fixture split the same pinned source rows into two appends by
item-key parity. Both appends used the original date-band identity partition
specification, producing multiple files within a band. At both scales
the five held-out bands each spanned two files. Before either filtered query
ran, a standalone host called the Rust API for the one-band and five-band
groups and for a one-band LIMIT. The full-pass groups had to match both Trino
pins. For the unordered LIMIT, the fixture checked membership of the actual
returned row in both pins and reconciled the backend's telemetry with signed
traffic. This is a physical-cost qualification on a fixed reader binary. The
serving PostgreSQL planner continues to use its existing path costs.

The split layout contained 41 files over 22 identity values at each scale.
Each row in the table is one held-out execution. For both LIMIT runs the
reader opened one of the two eligible Parquet files. All six queries issued
zero HEADs. Bytes count object response bodies at the signed proxy.

| Scale | Filter / demand | Eligible files | Forecast GETs | Observed GETs | Forecast bytes | Observed bytes |
|---|---|---:|---:|---:|---:|---:|
| SF1 | one band | 2 | 20 | 20 | 213,412 | 213,412 |
| SF1 | five bands | 10 | 90 | 90 | 909,536 | 909,536 |
| SF1 | one band, LIMIT 1 | 2 | declined | 13 | declined | 153,171 |
| SF10 | one band | 2 | 34 | 34 | 1,990,625 | 1,990,625 |
| SF10 | five bands | 10 | 146 | 146 | 9,081,466 | 9,081,466 |
| SF10 | one band, LIMIT 1 | 2 | declined | 13 | declined | 291,230 |

The independent manifest acquisition cost 136 GETs and 3 HEADs per scale,
with 23,936 bytes at SF1 and 24,077 bytes at SF10.
These requests would matter if a host opened manifests solely to forecast.
Keep a scoped local summary or reuse already-required manifest work before
considering a serving path. The next qualification varies manifest traversal
and row-group coverage inside one surviving file. [Measured outcomes](#manifest-traversal-and-within-file-coverage)
[SF1 receipt](fixtures/managed-file-forecast-sf1.json) · [SF10 receipt](fixtures/managed-file-forecast-sf10.json)

Build the fixture host in the Rust workspace, then run from the repository
root with the fixture fork and object store configured. Substitute `sf10` and
source pin `1016580327535227548` for the larger input.

```sh
cargo build --locked --release --manifest-path src/backend/access/lakehouse/core/Cargo.toml --example file_pass_forecast
python3 src/test/lakehouse/fixtures/managed-cut-pruning-scale.py --scale sf1 --source-pin 6059338192992041751 --split-files src/backend/access/lakehouse/core/target/release/examples/file_pass_forecast --output /tmp/split-sf1.json
```

## Manifest traversal and within-file coverage

The SF1 and SF10 controls use the same retained catalog-sales rows as the
previous qualification. Two disjoint date-band appends produced two data
manifests. Trino sorted each band by item and wrote Parquet groups of up to
8,192 rows. Each comparison uses one pinned, delete-free v3 copy, one
identity partition field, the same three projected columns and serial scans.
Each query's ordered aggregate matched both the pinned Trino source and copy.

For each host path the fixture calibrated on one complete pass, then froze
three candidate forecasts before either selective query ran. The date-band
candidate assumes the same metadata traversal and unchanged within-file
coverage. A second candidate changes only the manifest set. A third retains
the file ordinals and completes the query but adds an item bound inside each
file. The shared kernel declined both changed physical scopes. The FDW and
managed role bindings are checked separately. Each statement still passes its
reader's ordinary admission and evaluates the exact SQL predicate.

The independent metadata control reads the manifest list, then compares
opening both data manifests with opening only the one whose identity bounds
include the band. Both traversals located the same surviving file. This
fixture restricts that comparison to a verified single spec with no deletes.
The signed native traces show which manifests each serving reader actually
opened. Manifest-list inspection, independent manifest reads and footer
inspection each have separate receipts; they are outside the query's cost.

| Scale | Pinned predicate | Matching rows | Row groups retained / examined | GETs | Origin response bytes |
|---|---|---:|---:|---:|---:|
| SF1 | date band | 72,518 | 9 / 9 | 33 | 145,858 |
| SF1 | date band + item bound | 32,777 | 5 / 9 | 21 | 95,419 |
| SF10 | date band | 729,796 | 90 / 90 | 276 | 924,508 |
| SF10 | date band + item bound | 368,646 | 46 / 90 | 144 | 505,371 |

Each row represents one execution per host path. Managed and FDW agreed on
the signed request multisets, exact result, and groups examined and pruned.
The whole-band forecast matched GETs and bytes on both scales. Adding the
item bound retained the same Parquet file but changed the read ranges. Using
the whole-file forecast for that candidate would overstate its cost.

Both native paths read both manifests in all six query shapes across the two
scales. One manifest GET per statement with the selected band was disjoint,
carrying 9,091 bytes at SF1 and 11,628 bytes at SF10. The independent traversal of manifest
objects alone went from two GETs and two HEADs to one GET and one HEAD.
These counts describe two different transports. The native meter observed
zero HEADs during the queries. A manifest skip in the serving reader still
needs versioned summary admission, delete applicability, error semantics and
identity checks on the authorized pin.

For the next cost model, charge the shared traversal separately and score
only the ranges that a reader can schedule inside the surviving files.
A retained-group fraction alone cannot price footer reads, projected column
chunks or range unions across groups. Keep the native fallback for an
uncertified physical scope. This trial measures origin I/O on sorted copies;
it supplies no workload-wide latency estimate.
[SF1 receipt](fixtures/reader-coverage-geometry-sf1.json) · [SF10 receipt](fixtures/reader-coverage-geometry-sf10.json) · [Managed event semantics](../19-query-shape-taxonomy-and-cost-model.md#reader-event-and-training-columns)

To replay, build the same fixture driver as above. The command below uses
the SF1 pin. Use the SF10 pin above for the second run.

```sh
python3 src/test/lakehouse/fixtures/reader-coverage-geometry.py --scale sf1 --source-pin 6059338192992041751 --driver src/backend/access/lakehouse/core/target/release/examples/file_pass_forecast --output /tmp/coverage-sf1.json
```

## Projected ranges after row-group pruning

The per-file Rust estimator takes a parsed Parquet footer, physical leaf
ordinals and a complete observation of successful range reads on the same
immutable object. It reuses the decoder's chunk mapping. An observation
qualifies when the data GETs cover every nonempty projected chunk exactly
once and each GET contains whole, touching chunks in one group. The remaining
GETs must cover the footer exactly. Splits, overlaps, extra bytes, requests
crossing groups and incomplete traffic invalidate the calibration. The host
checks response lengths and binds the observation to its authorization,
visibility cut, table and snapshot, physical file, footer, projection, cache
state and reader policy. [Kernel API](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_estimate/projected_range.rs)

The summary stores one request/byte total per group and one for the footer.
A forecast adds the footer once and visits each selected group once, using
constant scratch space and no origin reads. Charge shared metadata once per
verified traversal across the statement. Parsing or fetching a footer solely
to estimate costs has a separate acquisition cost. The caller must certify
complete consumption and stable group-local read behavior for the target.
Partial demand, an empty or unknown group selection, changed projection or
policy, and transport interactions across groups require ordinary costing.
A full calibration under one policy alone cannot prove its boundaries will
remain stable under a different selection.

The signed statement control uses `lakehouse.stats_source=recorded` and
checks the statistics source and memo capacity on every measured connection
after setting the reader role. The enrolled FDW and bound managed cut fall
outside the remote dynamic-statistics path. For an eligible unscoped FDW
with `dynamic`, planning can issue additional catalog and object requests.
A backend statistics-memo hit still validates the catalog pointer. Account
for those requests separately before adding execution costs. This fixture
requires the signed statement-wide object-store requests to reconcile with
executor storage attempts. REST catalog calls are outside that meter. A memo
hit supplies no evidence about the range boundaries, footer cache or manifest
traversal at execution. [Planner statistics sources](06d-planner-statistics-sources.md)

The signed SF1 and SF10 controls used an ordered, delete-free Parquet copy
of pinned catalog sales. The fixture froze four group selections for each of
two SQL projections on both the FDW and managed readers before running the
held-out statements. PostgreSQL results matched both the pinned Trino source
and copy. Group counts matched independent footer statistics. All 32
forecasts matched the observed GETs, HEADs and response bytes. Independently
replaying the corresponding calibration ranges reproduced each held-out
Parquet request multiset and its successful response lengths. Each statement
included four shared metadata GETs and two footer GETs. The table includes them. All had zero
HEADs. Each cell reports GETs / response bytes for one statement.

| Scale | Item predicate | Groups retained / examined | Three-column SQL, both readers | Two-column SQL, FDW | Two-column SQL, managed |
|---|---|---:|---:|---:|---:|
| SF1 | prefix | 5 / 9 | 21 / 95,437 | 16 / 58,103 | 21 / 95,437 |
| SF1 | suffix | 5 / 9 | 21 / 92,125 | 16 / 55,933 | 21 / 92,125 |
| SF1 | interior | 5 / 9 | 21 / 93,959 | 16 / 56,640 | 21 / 93,959 |
| SF1 | point | 2 / 9 | 12 / 54,734 | 10 / 39,773 | 12 / 54,734 |
| SF10 | prefix | 46 / 90 | 144 / 505,354 | 98 / 161,869 | 144 / 505,354 |
| SF10 | suffix | 45 / 90 | 141 / 487,482 | 96 / 158,010 | 141 / 487,482 |
| SF10 | interior | 33 / 90 | 105 / 378,906 | 72 / 132,551 | 105 / 378,906 |
| SF10 | point | 2 / 90 | 12 / 78,020 | 10 / 63,087 | 12 / 78,020 |

The SF1 prefix and suffix each retained five groups. Their different byte
totals show why group counts alone miss part of the cost. On the two-column
SF10 prefix, the bound managed reader transported all three physical leaves,
including unused `qty`. The FDW transported `grp` and `item`. Both returned
the same rows. On this layout the difference is one GET per retained group.
The subsequent [managed-cut projection qualification](#managed-cut-projection)
conveys a required-field set to eligible certified cuts. Include residual predicates, rechecks and any
delete or overlay keys, preserve slot mapping across schema evolution, and
exercise the full-width fallback when the cut cannot certify coverage.
Compare both paths at identical SQL results and group coverage before using
the estimate to rank paths. [Managed planner](../../../src/backend/access/lakehouse/managed_scan.c) · [Join tile dependencies](08e-iceberg-join-tiles.md)

The comparison measures request geometry from one execution per cell on a
signed loopback store. It establishes neither a latency distribution nor a
deployed planner saving. The independent footer inspection cost two GETs
and one HEAD per scale, outside each SQL statement. Reuse a footer already
available under the host's admission and privacy policy. The diagnostic
executable accepts local evidence and requires no PostgreSQL connection.
Embedded Python and ProximaDB adapters still require independent integration
qualification. [SF1 receipt](fixtures/projected-range-forecast-sf1.json) · [SF10 receipt](fixtures/projected-range-forecast-sf10.json)

Build the driver with the workspace lockfile. Run this fixture from the
repository root with the PostgreSQL, Trino and signed storage fixture
configured. For SF10 use `--scale sf10 --source-pin 1016580327535227548`.

```sh
cargo build --locked --release --manifest-path src/backend/access/lakehouse/core/Cargo.toml --example projected_range_forecast
python3 src/test/lakehouse/fixtures/projected-range-forecast.py --scale sf1 --source-pin 6059338192992041751 --driver src/backend/access/lakehouse/core/target/release/examples/projected_range_forecast --output /tmp/projected-sf1.json
```

## Managed-cut projection

The managed serving path now uses the certified column set for eligible
filtered v3 cuts. These controls compare the same two-column SQL on the
same pinned source data as the earlier forecast. Each run creates a sorted
copy, so immutable object identities and shared metadata byte lengths can
differ between runs. Within each new run, managed and FDW queries share the
same copy. All 32 held-out ordered result digests agree with the preceding
qualification. Both readers issued identical data-file requests in every
new calibration and held-out case, including the three-column control.

| Two-column prefix | Groups retained | Previous managed GETs / bytes | New managed GETs / bytes | New FDW GETs / bytes |
|---|---:|---:|---:|---:|
| SF1 | 5 of 9 | 21 / 95,437 | 16 / 58,111 | 16 / 58,111 |
| SF10 | 46 of 90 | 144 / 505,354 | 98 / 161,862 | 98 / 161,862 |

At SF1, two additional controls used nonadjacent `grp` and `qty` fields.
For band 26942, `count(*), sum(qty)` returned 72,518 and 3,650,565.
Adding `qty % 7 = 1` to the filter returned a count of 11,064. Both matched
the FDW and pinned Trino result, and EXPLAIN ANALYZE reported two applied
columns even when only the residual filter needed `qty`.

Totals in the table include shared metadata and both footer requests. At SF10 this
removes one GET per retained group and about 68% of object response bytes.
One execution per cell qualifies the wire geometry. Latency distributions
and workload-wide savings require separate runs. Supply
`--require-projection-parity` to the preceding fixture command to require
physical projection agreement as well as forecast accuracy.
[SF1 serving receipt](fixtures/managed-cut-projection-sf1.json) · [SF10 serving receipt](fixtures/managed-cut-projection-sf10.json) · [Admission and fallback rules](03-managed-visibility.md#column-projection-on-a-certified-cut)

## Paired managed projection latency

The latency fixture compares the installed reader immediately before #270
with the reader that includes #270. At each scale it materializes one sorted
v3 copy, then independently enrolls both PostgreSQL clusters on the same
UUID, pin and signed storage proxy. Each query's ordered result must equal
both the pinned source and the copy in Trino. An untimed EXPLAIN ANALYZE
checks the plan tree, grouping, sorting, filter and projection decision.
The two-column prefix and point queries exercise different row-group counts.
The three-column prefix uses every physical leaf and serves as a control for
timing differences at identical request geometry.

Each block runs 12 pairs per case after warmup. Six run the previous build
first and six run the new build first. Each case occupies each position in
the three-query rotation four times. Each sample opens a fresh reader
connection, sets the role and uses recorded statistics, serial scans and
storage-attempt telemetry. Client elapsed time starts immediately before
statement execution and ends after fetching the ordered result. Connection
setup, EXPLAIN, validation and receipt collection are outside that interval.
Server statement elapsed time and executor interval elapsed time are separate
receipt fields. A backend telemetry event must reconcile to the signed proxy
for every measured statement. The geometry hash covers file ranges, shared
object requests and response bytes.

In the second block the two stopped clusters exchanged reader installations.
Each block used a fresh Iceberg copy of the same pinned source. Read the
blocks separately because both the copy and measurement period changed.
The table shows median client milliseconds for each build. Paired saving is
the median of the 12 within-pair differences (previous minus current).
Brackets give the sample's 25th and 75th percentiles by inclusive linear
interpolation.

| Scale and case | First block before → after (ms) | Paired saving, median [IQR] (ms) | Exchanged before → after (ms) | Paired saving, median [IQR] (ms) |
|---|---:|---:|---:|---:|
| SF1 prefix narrow | 70.3 → 62.3 | 6.6 [4.7, 9.7] | 70.6 → 62.5 | 9.6 [7.0, 12.1] |
| SF1 point narrow | 48.7 → 44.9 | 3.2 [2.5, 4.3] | 49.2 → 45.7 | 3.2 [1.7, 6.0] |
| SF1 prefix wide | 71.4 → 68.5 | 0.9 [-0.2, 1.8] | 71.6 → 71.6 | 0.5 [-1.0, 1.6] |
| SF10 prefix narrow | 355.1 → 271.7 | 78.3 [69.9, 83.4] | 340.7 → 275.8 | 66.0 [60.8, 88.6] |
| SF10 point narrow | 49.6 → 46.7 | 3.0 [2.2, 3.8] | 49.3 → 47.2 | 2.2 [1.5, 4.3] |
| SF10 prefix wide | 368.8 → 361.5 | 4.9 [-1.2, 10.5] | 351.5 → 360.8 | -1.6 [-14.0, 7.0] |

The SF10 two-column prefix retained 46 groups. Requests fell from 144 to
98, and every pair in both blocks completed faster with the narrower reader.
The point query retained two groups and saved two requests. Its 2–3 ms
SF10 median saving is small alongside the wide control's variation. Across
the full-width comparisons the measured request multisets and response
bytes were identical within each block. Across all 288 timed executions
the result hashes matched the prior serving qualification. These controls
measure local serial execution with telemetry enabled. Estimating a saving
for a production query also requires its projection, group coverage,
concurrency and storage latency. [First SF1](fixtures/managed-projection-latency-sf1.json) · [Exchanged SF1](fixtures/managed-projection-latency-cross-sf1.json) · [First SF10](fixtures/managed-projection-latency-sf10.json) · [Exchanged SF10](fixtures/managed-projection-latency-cross-sf10.json)

Run the fixture on Linux with two disposable local clusters using separate
ports, the same socket directory, preloaded reader builds and the existing
Trino and signed-storage fixtures. Set `PGPORT` to the current reader and
pass the previous reader's port and both expected installed module digests.
The fixture checks each running backend's mapped module. To replicate the
exchanged block, stop both servers before restarting with their installations
exchanged, set the ports for those builds, and write a separate output.
[Fixture and arguments](../../../src/test/lakehouse/fixtures/managed-projection-latency.py)

For workload coverage, the ranked-query screen records which managed scan
nodes the planner selected and which source formats the executor can admit.
The stable v2 follow-up compares actual bytes and requests with the same
file and row-group coverage on an original repeated fact scan.
[Ranked workload coverage](08c-tpcds-hotspots.md#ranked-workload-coverage-of-managed-projection) · [q31 runtime qualification](08c-tpcds-hotspots.md#original-q31-on-stable-v2-managed-cuts)

## Superseded

2026-12-27. Add paired frequencies to the scalar diagnostic formats.
Two marginal distributions can hide a disjoint joint domain.

2026-12-16 · The integer diagnostic formerly required strictly increasing
bounds. Real ANALYZE samples with repeated keys lost all estimates under
that rule. Preserve the probability of each tied interval as described in
[repeated histogram bounds](#repeated-histogram-bounds). Reject malformed
singletons and MCV boundary collisions even for explicit JSON input.
