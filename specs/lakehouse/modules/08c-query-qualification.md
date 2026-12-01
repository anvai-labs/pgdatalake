# 08c — Qualification for native execution and cost

Module 08 owns the oracle, metrics and receipt. Modules 02, 03 and 06
must be able to develop against the same frozen fixtures independently.
See [batch ownership](02b-native-batch.md) and [planner inputs](06d-native-planning.md).

## Oracle and experimental controls

- Use a PostgreSQL heap oracle with the exact logical contents of every
  relation, including deletes and the visible managed overlay. Use Trino
  at the same published Iceberg pins as an independent storage oracle
  for qualified types. PostgreSQL is the authority for PostgreSQL SQL,
  authorization and MVCC semantics. Keep approximate or engine-specific
  outputs explicitly typed and normalized.
- Freeze query bytes, generator/tool version, parameter seed, scale
  factor, schema, table UUID and numeric snapshot ID per input instance.
  Record signed IDs losslessly. For a managed query record certified
  base pins plus the visible segment identities or a digest and exact
  counts of the retained cut where the fixture is allowed to expose them.
  Match SQL types, duplicate multiplicity, nulls, errors and digest.
  Compare result multisets for unordered queries and validate ordering
  and limit separately for ordered queries, accounting for nondeterministic
  ties. Use a total ordering in fixtures when exact row order is asserted.
- Compare one flag at a time on the same build and pins. Retain default
  and candidate as separate observations. Profile bare preparation,
  first row and completion, plan and executor CPU, loops per node,
  estimated/actual rows, phase costs, decode/slot counts, storage bytes,
  requests/retries by kind, live cache state, peak RSS and temp spill.
  Use EXPLAIN FORMAT JSON for observed plan structure. Measure normal
  SQL timing separately from instrumented EXPLAIN. A missing metric is
  unknown. A fixture must never print a hard-coded observed plan shape.
- Capture PostgreSQL and Rust build flags/ver, GUCs, permission profile,
  machine and storage provider, memory, concurrency, client/result
  consumption, timeout, and cold/warm protocol. Name the cache levels
  reset and held warm. Record timeouts, errors and mismatches in the
  denominator. Report median from at least five successful samples in
  a complete cell, p95 from 20 and p99 from 100 as provisional minimums,
  with sample count and uncertainty. Otherwise show raw samples and
  unreported percentile fields. Never infer a p99 from a query sweep
  covering different jobs. Report object price assumptions and cost per
  successful equivalent query separately from wall time.

The smallest I/O receipt uses a fake provider with an exact request
script. Permit one catalog resolution per cold authorized FDW statement
where metadata is not already authorized and pinned. List the allowed
immutable keys/ranges and expected open counts separately. Expect zero
requests at plain EXPLAIN, LIMIT 0 and mapping denial. On rewind of a
held managed cursor expect zero ref resolutions and the same pin/cut,
even if a legitimate data range must be fetched again. Quantify real
profile retries and cache hits independently of this deterministic test.

### Block cache and predicate controls

For an FDW scan compare block cache on/off at each fixed predicate
setting. Confirm both settings are registered in `pg_settings` after
the module loads. A custom GUC placeholder can accept `SET` without
changing execution. Prove that off produces zero cache hits, misses,
and fetched bytes in `EXPLAIN ANALYZE` while the independent object
probe still records reads. The per-open Parquet byte window remains
active in both modes. Call this block-cache bypass. Report cold
provider, OS, and connection measurements only when those layers are
also controlled.

For each cache mode compare predicates on/off at the same pin. Use
exact ordered rows and a layout with a provably prunable file, retained
duplicates, NULLs, and an applicable position delete. Require an
observed drop in selected files with pruning enabled. Time prepared
SQL in balanced blocks apart from `EXPLAIN` and record catalog GETs,
object GETs, HEADs, transferred bytes, CPU and tail latency. Report
metadata and Parquet bytes separately where the provider probe can
identify them by object. Repeated remote statements can miss every
time because each open handle establishes its own storage authority.

## Milestone gates

| Gate and owners | Failing test before implementation | Required smoke afterwards |
|---|---|---|
| P0 — no wrong answer or leaked reader (02/06) | An integer fixture has groups [1,50] and [51,100]. Strict id > 60 must keep exactly [61..100]. Check the reversed comparison too. One float fixture contains id/value pairs (1, NaN), (2, 0.0), (3, 2.0), (4, NULL). Separate the NaN and 0 rows into a file/group with a finite high bound. Test both predicate orientations and isolate manifest, row-group and row-mask stages. Exercise float4 and float8. Include division by zero and cancel after a batch in FDW. | Integer > and >= emit their exact ranges. PostgreSQL comparison v > 1.5 returns ids [1,3] on the same pin for both flags. Record each pruned unit, literal cases and exact same-session retry results. Cover absent NaN counts and unknown comparator branches. Both stock and fork pass, with one effective close and no use after cancellation. |
| P1 — source of statistics and honest costing (06/08) | CTE has 999 rows in one bucket, one in another. Two literals in consuming quals produce identical fake NDV for both. Add a one-file-versus-many-files equal-row fixture, stale binding/ACL case and task-size skew for ANALYZE. | Receipts show separately estimated and actual row counts, observed operator names, both path costs, sample pin/coverage and the request/byte tradeoff. Plain EXPLAIN and LIMIT 0 use zero catalog and object requests. Unauthorized scope cannot reveal a per-binding estimate. |
| P2 — shared batch boundary (02/06) | Synthetic predicate input column is absent from output; deletes target file-absolute positions across a skipped group. Inject error between advancing and converting a batch. | Prove no row or duplicate loss, correct ordinals, no retained borrowed views, bounded memory and only expected provider reads. Run reference slot and batch paths. Disabled grouping with position deletes is a valid decline. |
| P3 — managed and published parity (03/06/08) | Parent has [10,20,20] after applying Iceberg deletes. One visible staged 20 publishes; a later staged 30 is visible only to a fresh snapshot. Hold a cursor while ref advances. | An old cut yields [10,20,20], middle [10,20,20,20], fresh [10,20,20,20,30]. Independent published reader sees the parent/child bags at the exact pins. Rewind at the same cut without ref resolution, rollback a separate staged row, and refuse expired/invalid input before any row. Repeat under RC statements and RR held snapshots with the ordinary native path as control. |
| P4 — one upper operation (02/03/06) | COUNT with an applicable delete, residual predicate, duplicate visible staged rows, and another plan with artificial bigint overflow. | Filtered exact COUNT agrees with the row path, declining unsupported proof safely. Prove NULL and empty aggregate behavior, end-to-end conversion count reduction, and unchanged result when a query forces native aggregation. Record memory, spill, interrupt and rescan. |
| P5 — expand only on evidence (06/08) | q1/q6 loss case, q4 skew, a layout that rewards separate scans, and a held portal across publication for any shared path. | Show per-family gains against native controls at frozen snapshots on local fast and storage-latency profiles. Require result parity across stock FDW, fork FDW and applicable managed shape. Show no meaningful cost or tail regression in off-target controls. |

The small correctness fixtures run in native CI. Performance targets are
hypotheses until measured. Candidate first targets are zero wrong results,
zero unauthorized origin requests, lower end-to-end CPU on the chosen
transport-bound shape, and no more than a 5% regression in median and p95
latency or cost on the agreed small control set. Report observed variance
before interpreting that 5% hypothesis. If the confidence interval spans
the target, retain the experiment flag. A useful path must earn back its
startup, memory and request cost at the intended concurrency.

## Benchmark sequence

1. Start with frozen q1, q4 and q6. Use one projection/transport-heavy
   query, one pruning-heavy query, one mixed join and a LIMIT control.
   Run SF1 for diagnosis, SF10 for the first decision. Capture q4 CTE
   input passes, cardinality, temp spill and join loops separately. Isolate
   the heuristic, pruning, row filtering and the proposed pivot.
2. Expand to the generated TPC-DS template set with documented variants,
   seeds, skips and failures plus selected TPC-H controls. The checked-in
   1–10 files are a subset. Keep a nightly or controlled full sweep
   separate from per-commit CI. Reuse scripts/perf/pinned_receipt.py
   for exact FDW pins and digests. Add order and managed-cut receipt
   support as independent harness work.
3. Run warm and cold cells at 1 and at a documented concurrent-reader
   count. Collect burst behavior, time to first row, GETs/bytes and
   useful correct queries per unit cost. Advance to SF100 and more
   providers only when these results isolate a capacity limit or when
   required for a published release claim.

This is internal decision evidence. A TPC result claim needs separate
compliance and reporting. [TPC specifications](https://www.tpc.org/tpc_documents_current_versions/current_specifications5.asp)

## Repeated-scan controls

Run the original q9 SQL with the narrow projection fix and the explicit
one-scan SQL on the same two pins. Keep the one-scan SQL as a correctness
and work-reduction oracle. Measure candidate sharing separately from
predicate and read-range changes. Record demand per branch, full plan and
loops, time to first row, HEAD/GET/range operations, range bytes, CPU,
peak memory, PostgreSQL temporary blocks and exact result digest. Sweep
two `work_mem` settings, caching off and qualified warm reuse. Record
the sample count and latency distribution. Treat a single run as a smoke.

Start with one identical-pin FDW case that has a duplicate `20` and a
NULL in its predicate column. Expect the exact native output bag and less
origin work when two live branches demand the same narrow input. Turn
one branch off with CASE and put division by zero in its inactive
expression. Verify the dormant branch stays unexecuted. Use disjoint
partitions as the decline or native-win control, plus different pins,
permission identities and an early cursor close. Repeat the same test
through both FDW packages. For managed reads, use the P3 old, middle and
fresh bags, include a publish during a held portal, and require the
same covered member set on rewind. Heap-only plans remain native with
zero Lakehouse origin operations.

## Default-plan join controls

Run these controls with all ordinary join methods enabled. A run with
join GUCs changed can validate receipt parsing or measure a
counterfactual. It cannot qualify the planner's default decision.

| Control | What the receipt must establish |
|---|---|
| Broad fact input and an expensive repeated inner scan | Estimate both inputs from their post-filter rows. Compare the default plan with legal alternatives. Measure inner loops, catalog resolutions, data reads, decode and spill. A hash join, merge join or materialized inner plan can each avoid repeated origin work. |
| Selective input and cheap local indexed lookups | Use the same large underlying Iceberg fact with a predicate that yields a few rows. Price the local PostgreSQL lookups at their actual outer cardinality. Preserve the inexpensive nested-loop option. |
| Materialized CTE with skewed consumers | Record producer rows, rows examined and emitted per reference, key NDV, temp blocks and join loops. Separate one origin scan from repeated local tuplestore passes. Compare declared CTE materialization behavior and an equivalent eligible fold separately from join settings. |
| Published FDW versus managed cut | Use the same logical fact contents, with part of the managed input visible only in its retained overlay. Compare the estimated rows, bytes and scope of each route to executor-observed counts. Include an unavailable or stale managed estimate and verify the documented fallback. |

Promote on exact results and a repeatable improvement across these
controls. Account for LIMIT startup, warm and cold reads and spill under
the stated memory budget. Record join nodes as observations. A fixture's
specific join label is not a general production rule.
