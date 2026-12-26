# Stock PG19 grouped CTEs under full demand

[Observations, build identities and three experimental patches](stock-cte-demand-sf10.zip)
· [Previous LIMIT comparison](stock-cte-sf10.md)
· [Planner decision](../../../19-query-shape-taxonomy-and-cost-model.md)

**Keep the stock defaults.** The SF10 experiment on 25 December 2026
found two interacting estimate errors. Correcting either in isolation
made at least one estimate worse. Correcting both improved the outer
estimate on the filtered MAX query but left the dominant producer work.
The measurements do not establish a consistent latency or spill saving.
The experimental code stays in the evidence archive.

## Full demand

These are SQL file ordinals. Remove only the trailing LIMIT 100 to demand
the entire ordered result. All three queries order by every projected
column. Every full fetch matched the native PostgreSQL type OIDs, row
count, typed multiset and sequence. The previous limited timings have
a different workload and build.

First, hold the pivot on and toggle the prototype key estimate on a
single build. Each cell gives a median in seconds and the range of three
full fetches. The estimate columns are from the first consumer merge
join in separate full-demand EXPLAIN ANALYZE executions.

| Ordinal | Actual rows | Existing estimate | Key estimate | Existing seconds | Key seconds |
|---|---:|---:|---:|---:|---:|
| 4 | 637 | 138,524,292,970,400 | 189 | 20.8017 (20.6981–21.3270) | 21.1842 (20.4427–21.7846) |
| 11 | 4,274 | 5,458,501,107 | 1,202 | 10.8611 (10.7385–10.9726) | 11.0986 (10.7653–11.5458) |
| 78 | 4,451 | 48 | 12 | 9.7283 (9.2047–10.5705) | 9.2843 (8.9736–11.5228) |

The producer is the grouped CTE. The consumer joins its scans. All three
plans used merge joins for the consumers. The prototype changed join
order and left producer estimates unchanged. Root temp blocks include
descendants. The pairs below give reads / writes for one profile each.

| Ordinal | Estimated producer rows | Produced rows | Existing temp blocks | Key temp blocks |
|---|---:|---:|---:|---:|
| 4 | 47,230 | 487,204 | 250,369 / 250,378 | 250,367 / 250,376 |
| 11 | 33,118 | 454,096 | 143,061 / 143,065 | 143,059 / 143,062 |
| 78 | 321 | 454,585 | 76,627 / 76,630 | 76,627 / 76,630 |

For 4 and 11, key estimates alone with the pivot off still left nested
loops in the plan. The archived matrix covers plans only for these
unfolded shapes. Ordinal 2, a nonmatching CTE, kept identical recorded
nodes and root cost across all four settings. The selective LIMIT 1
controls also cover plans only.

## A repeated restriction on ordinal 78

The input already restricts a year to two values. The pivot pushes the
same two equalities through an OR. In the recorded plans the original
IN alone estimates 426 rows per date scan, the generated OR alone 425
and the conjunction four. Without either, it estimates 42,970. To obtain
the last two input variants we removed the IN from both branches of the
diagnostic SQL and compared pivot off and on. Those two plans supply no
result or latency comparison. The count of four is consistent with treating
the two restrictions as independent.

A second prototype keeps the original IN, grouped keys, aggregate FILTERs
and outer predicates. It suppresses just the generated OR when a top-level
conjunct covers the identical integer column and ordered literal expressions,
including an exact implicit integer to bigint widening. The pivot stays enabled in every arm. The following estimates and
root writes come from full-demand profiles on three separate builds.

| Build | Date scan estimate | Producer estimate | Outer join estimate | Root temp writes |
|---|---:|---:|---:|---:|
| Release | 4 | 321 | 48 | 76,629 |
| Skip duplicate | 426 | 33,210 | 5,520,048,775 | 76,630 |
| Skip duplicate and estimate key | 426 | 33,210 | 1,206 | 76,629 |

Each date scan actually returned 243.67 rows per loop over three loops.
Producer and outer actuals were 454,585 and 4,451. Even with both changes
the producer estimate is low by 13.7×. A better estimate at the scan
does not by itself qualify the consumer plan.

| Build | Original LIMIT 100, seconds | Full demand, seconds |
|---|---:|---:|
| Release | 6.1711 (5.9113–7.4664) | 9.3473 (9.2688–10.0398) |
| Skip duplicate | 6.0463 (6.0338–6.1251) | 9.8551 (9.3298–10.2086) |
| Both, separate series | 6.1148 (5.8995–6.2937) | 9.8040 (9.3850–10.0131) |

These are three-sample medians and ranges. The first two builds ran
in alternating order, with private server restarts at module changes.
The combined build ran later, unpaired. Host load, background activity,
restart effects and cache warmth were uncontrolled. Compare timing only
within the same demand and result. No speedup is inferred.

## How to reproduce and audit

1. Use the unmodified stock PostgreSQL 19.0 server, C collation, PGXS
   extension 0.1-fdw and release Rust core. The release module came from
   d3e56f857a78a133fc7910577aea4f2715e22bd6. The experimental base
   3430b8ed98ec26d61587e7fa87ee6a8fd10b4d43 adds documentation only.
   Each archived patch applies separately to this base. Use disposable
   installations. Never replace a loaded module. The manifest records
   binary and input hashes.
2. Use the [independent PyIceberg load](https://github.com/anvai-labs/pgdatalake/blob/3430b8ed98ec26d61587e7fa87ee6a8fd10b4d43/specs/lakehouse/modules/fixtures/stock-native-inputs-sf10.json)
   for the native PostgreSQL reference. We copied a stopped database
   after checking shutdown state and verified an unchanged control file.
   Two initial setup attempts lacked a running reference and executed no
   benchmark SQL. Attach customer, date_dim and the three sales tables
   through Lakekeeper and S3-compatible storage with the recorded column
   names, types and explicit snapshot IDs. Run ANALYZE once. Check UUID,
   schema ID, snapshot, snapshot schema ID, metadata location hash and
   resolved attachment snapshot before and after each series. These checks
   establish individual table identities, without cross-table atomicity.
3. Use a new read-only session for every observation. Load the module
   before planning. Use dynamic statistics, 256 MB work memory, two workers
   per gather at most, JIT off and CTE predicate pushdown off. Discourage
   nested loops only on the native reference. Allow 30 s for plans, 120 s
   for foreign executions and 180 s for native executions. Measure execute
   through fetch and compute [both hashes](../../../../../scripts/perf/pinned_receipt.py)
   afterward. Capture plans with `EXPLAIN (VERBOSE, FORMAT JSON)`.
   Profile separately with
   `EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, VERBOSE, FORMAT JSON)`.
   Keep buffer reporting enabled to capture temporary blocks. Plan rows
   and actuals are per loop.
4. In the first observations file, baseline records the release with
   one full native and one full pivot run for 4 and 11. The matrix
   crosses pivot and key estimates on the candidate patch. The experiment
   estimates only self-join keys on eligible top-level CTEs with known
   statistics for a common authorized source column. It does not infer
   population size from requested literals. The exec and pairs series
   contain the first and remaining pairs, reversing order each round.
   The native full result for 78 is in exec. The stats_applied field counts debug
   messages retained by the client. Use positive counts only in plan-only
   probes. Later messages can displace these in executions and profiles.
5. The date plans file records the four diagnostic plans. The confirmation
   file contains release, filter-only and combined observations plus the
   original native reference for 78. Use the [offline audit](../../../../../scripts/perf/test_native_result_audit.py)
   to verify SQL hashes, settings, controls, plan observations and typed
   returns. The archive contains node projections. It does not capture
   all plan properties or physical origin attempts.

No GET, HEAD, LIST or transferred-byte comparison is available from this
stock harness. Launch durations, billing shape and network charges were
unmeasured. Withhold request, transfer and compute cost claims. These
local results do not qualify a live cloud, a managed scan or a stock
default.
