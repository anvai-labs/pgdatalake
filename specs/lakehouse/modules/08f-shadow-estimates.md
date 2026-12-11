# Reusing PostgreSQL statistics and Lakehouse execution history

Fork 1.29 and stock PG19 FDW 1.1-fdw expose operator-invoked SQL diagnostics. The Anvai Lake core supplies the integer join estimator and the conditional full-pass I/O estimate. PostgreSQL supplies the caller's visible catalog statistics, build input and event history. These functions run on explicit demand. There is no serving planner hook in this slice.

| Evidence | Suitable use | Scope |
|---|---|---|
| pg_class, pg_statistic through pg_stats, and PostgreSQL extended statistics | Start with native size, frequency, histogram and within-table statistics. Explicit FDW ANALYZE populates the core catalogs. The shadow integer estimator consumes the current single-column sample. | Estimates are refreshed in place. A catalog row carries no Iceberg UUID/pin, parameter binding or execution history. |
| pg_stat_statements, when enabled | Prioritize recurring statements by calls and aggregate cost. Match the same database, user, normalized query and reporting interval, including top-level scope where known. Aggregate before joining to individual events to avoid multiplying costs. | Its plans column counts planning calls when planning tracking is on. Individual plan trees require a separate capture such as auto_explain logs. |
| lakehouse.query_stats.reader_event and separately captured EXPLAIN | Attribute selected node estimates, observed loops and rows, and storage counters to a completed execution. Compare estimates to demand actually served. | The fork's optional plan-row instrumentation in PR #152 adds the node array. An older event, a parallel record or a truncated node list yields no historical node rows. Stock users can pass a compatible exported event. |

A normalized query ID groups different literals and can span plan changes. Use it to find candidates. Before reusing a measurement, establish the authorized input, pin, exact predicates and bindings, projection, demand and physical read policy. The catalog's existing privilege and RLS checks apply through pg_stats. Query-event inspection requires access to the source event. [PostgreSQL planner statistics](https://www.postgresql.org/docs/19/planner-stats.html) · [pg_stat_statements](https://www.postgresql.org/docs/19/pgstatstatements.html) · [auto_explain](https://www.postgresql.org/docs/19/auto-explain.html) · [Plan-row instrumentation](https://github.com/anvai-labs/pgdatalake/pull/152)

## Shadow an integer equality join

For an unfiltered fact input with a built-in smallint, integer or bigint key, supply the complete authorized build keys after filtering. Duplicates contribute duplicate pairs. NULL keys do not match. An operator studying pinned inputs can issue the following in its authorized benchmark session.

```sql
SELECT lakehouse.shadow_integer_join_rows(
    'bench.store_sales', 'ss_sold_date_sk',
    ARRAY(SELECT d_date_sk::bigint FROM bench.date_dim
          WHERE d_year = 1999 AND d_moy = 4));
```

Acquiring build keys can read remote objects. During qualification, acquire each domain once outside planning, reuse it where its scope agrees, and measure this cost separately. The estimator itself reads local catalogs. Only an eligible plain base input is modeled. The SQL adapter declines active RLS, hidden statistics, inheritance parents and unsupported types. For this diagnostic the operator must establish the correct binding and scope for the analyzed relation. No pruning or planner decision can use its result as proof.

The Rust estimator accounts for frequent keys explicitly and distributes the remaining mass across equal-depth histogram bins. Within each bin it assumes a uniform density among integer positions after removing common keys. Sparse keys and skew across files can violate that assumption. The SQL path limits the domain to 4,096 entries, including duplicates and NULLs. The estimator returns SQL NULL when it lacks support, including an unrepresented key outside the histogram or a sample whose mass is already accounted for. A missing sample differs from a measured empty build. The JSON adapter bounds its input to 1 MiB. Array acquisition, SQL construction and parsing are diagnostic costs. Embedded callers can use the same typed Rust inputs directly. [Integer estimator](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/join_estimate.rs)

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
the forecast outside the serving planner. The current managed CustomPath still
applies its 0.9 factor to PostgreSQL page and tuple costs.
[Managed path costing](../../../src/backend/access/lakehouse/managed_scan.c) · [Statistics sources](06d-planner-statistics-sources.md) · [Reader and host dependencies](02f-file-reader-dispatch.md#delivery-dependencies)
