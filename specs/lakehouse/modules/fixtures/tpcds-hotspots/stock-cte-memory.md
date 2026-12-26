# Stock PG19 grouped CTEs under two memory budgets

[Raw samples and profiles](stock-cte-memory.json) ·
[Runner](../../../../../scripts/perf/grouped_cte.py) ·
[Offline checks](../../../../../scripts/perf/test_grouped_cte.py) ·
[Prior SF10 evidence](stock-cte-demand-sf10.md) ·
[Planner decision](../../../19-query-shape-taxonomy-and-cost-model.md)

**Keep the current defaults.** PostgreSQL chose hashed aggregation with a
merge join in all four unforced serial plans. With 32 MiB of work_mem this
combination had the lowest observed median for both demands. At 512 KiB
it wrote the fewest temporary blocks at full demand, yet had the highest
full-demand median. Many ranges overlap. Three trials and a single
synthetic distribution cannot establish a reliable latency ranking.

## Local runtime and loopback fixture, 26 December 2026 UTC

One client, stock PostgreSQL 19, release FDW, one pinned Iceberg v2
table at snapshot 501. A generated heap supplied 262,144 rows with a hot
key, sparse periods, NULLs and repeated keys. The loopback fixture
serialized these plus a sentinel to one Parquet file and removed the
sentinel by position delete. The query explicitly materializes two
filtered sums grouped by key and variant, then joins two consumers on key
with a residual comparison. This isolates a physical shape after folding.
It exercises neither rewrite eligibility nor the joins below a real SF10
aggregate. Each of the 48 timed results matched the heap query in type
OIDs, count, multiset and sequence. Ordering by key and both variants
uniquely identifies each pair. Full demand returned 21,576 rows.

Each time is the median (minimum–maximum) of three client fetches in ms.
Groups and writes are from one separate analyzed execution per cell.
Writes are inclusive 8 KiB temp blocks. The producer includes its input
sort, and the root includes the producer. Never add these columns.

| Demand | work_mem KiB | Producer | Consumer | ms | Groups emitted | Writes producer / root |
|---|---:|---|---|---:|---:|---:|
| Full | 512 | Sorted | Merge Join | 271 (235–297) | 32768 | 1699 / 13389 |
| Full | 512 | Hashed | Merge Join | 325 (293–351) | 32768 | 1385 / 1751 |
| Full | 512 | Hashed | Hash Join | 293 (280–328) | 32768 | 1385 / 1912 |
| Full | 512 | Sorted | Hash Join | 261 (209–301) | 32768 | 1699 / 2226 |
| Full | 32768 | Sorted | Merge Join | 246 (225–249) | 32768 | 0 / 0 |
| Full | 32768 | Hashed | Merge Join | 196 (194–234) | 32768 | 0 / 0 |
| Full | 32768 | Hashed | Hash Join | 233 (166–245) | 32768 | 0 / 0 |
| Full | 32768 | Sorted | Hash Join | 264 (220–330) | 32768 | 0 / 0 |
| 100 | 512 | Sorted | Merge Join | 243 (197–361) | 151 | 1699 / 1699 |
| 100 | 512 | Hashed | Merge Join | 272 (263–415) | 32768 | 1385 / 1751 |
| 100 | 512 | Hashed | Hash Join | 226 (226–317) | 32768 | 1385 / 1795 |
| 100 | 512 | Sorted | Hash Join | 372 (364–407) | 32768 | 1699 / 2109 |
| 100 | 32768 | Sorted | Merge Join | 343 (147–468) | 151 | 0 / 0 |
| 100 | 32768 | Hashed | Merge Join | 190 (141–384) | 32768 | 0 / 0 |
| 100 | 32768 | Hashed | Hash Join | 235 (160–257) | 32768 | 0 / 0 |
| 100 | 32768 | Sorted | Hash Join | 319 (302–538) | 32768 | 0 / 0 |

- All profiled scans emitted 262,144 rows. Under LIMIT 100, merge joins
  emitted 101 rows and hash joins emitted 21,576. Only sorted aggregation
  with a merge join stopped producing groups early. Treat those 151 groups
  as partial demand. Full demand produced 32,768 groups against 26,214
  estimated, with a planned output width of 24 bytes.
- Every profiled hashed aggregate at 512 KiB used five batches and reported
  1,017 KiB peak. At 32 MiB each used one batch and reported 3,097 KiB
  peak. Width times groups alone would miss the spill risk. Account for
  transition and hash state separately from output rows. The reported
  peak covers a node. Simultaneous consumers, workers and concurrent
  queries need their own budgets.
- During **each timed fetch**, the fixture observed one catalog GET,
  16 object GETs, zero HEAD or LIST attempts and 800,140 object response
  bytes. The origin counts attempts and payload, excluding HTTP framing.
  Setup, ANALYZE, PREPARE and profiling are outside this window. There is
  no evidence of object savings. No monetary comparison is available.
  The local run lacks billed launch intervals, a priced compute shape,
  region, dated Spot and On-Demand rates, storage and network charges.

## Shadow replay

The [Rust test](../../../../../src/backend/access/lakehouse/core/anvai-io-plan/tests/aggregate.rs)
replays the four settings for each fixed consumer using the
[portable assessment](../../06f-portable-planning.md#grouped-aggregation-shadow-assessment).
It supplies the planned 26,214 groups and one instance. Sweep hypothetical
64 and 128 bytes per group with zero separate fixed overhead. For this
isolated sensitivity check set both budgets to twice work_mem. PostgreSQL
provided the per-node setting only. The shared budget and state sizes are
assumptions. No observed rows, batches, memory or timings enter the decision.

Both widths flag pressure at 512 KiB and fit at 32 MiB, consistent with
the observed batch counts. Treat merge as a consumer that can use group
order, hash as one that discards it, and LIMIT as possible early stop.
The shadow priority is to test sorted aggregation for limited merge at
both budgets. Its median was lower at 512 KiB and higher at 32 MiB.
At full demand with a hash join and 32 MiB it prioritizes hashing
(233 vs 264 ms). It abstains on the other five combinations, including
the full-demand merge where the observed ordering reversed with budget.
These are retrospective hypotheses. The limited merge case shows why
an early stop alone cannot justify a serving rule.

## Reproduction and limits

Use a fresh disposable database over a local Unix socket with the stock
extension installed on disk and a role allowed to create it. Select the
database with PGHOST, PGPORT, PGDATABASE and PGUSER. The transaction
rolls back on disconnect. The in-process HTTP fixture uses synthetic
credentials and does not test provider authorization.

```sh
python3 -B scripts/perf/grouped_cte.py > grouped-cte.json
python3 -B scripts/perf/test_grouped_cte.py
cd src/backend/access/lakehouse/core
cargo test --locked --release -p anvai-io-plan --test aggregate
```

The offline checks use the committed evidence and fixed scenarios.
Timing and ANALYZE samples may vary on replay. The runner sets recorded
statistics, runs ANALYZE, disables JIT, parallel query and reuse scope,
sets hash_mem_multiplier to 2 and leaves sorts available. It captures
a plan with the method preferences enabled, then controls hash aggregation
and join methods independently with nested loops disabled. Each round
follows table order, reversing the second round. The timer starts after
a fresh parameterless PREPARE and covers EXECUTE through Python fetch,
including plan acquisition. EXPLAIN EXECUTE checks the cached plan after
every fetch. Round one adds ANALYZE with buffers and node timing off.
These extra executions and the fixed order can affect cache warmth.
There is no cold-cache guarantee.

- Code and fixture helpers at `fc0ce0694dcd4fd0cf664ce9d66eed0b0c5b6443`
  plus the [measurement runner](https://github.com/anvai-labs/pgdatalake/blob/b7f9ba9091b69572c639cd925e73786b6e526e70/scripts/perf/grouped_cte.py)
  before the socket preflight was tightened, SHA-256
  `a131d1854c13c864567290a937b0bdd86010d1af23cfc069972f3b68273bc9ae`.
- PostgreSQL executable SHA-256
  `0ec92db2190dbab32c585f42ecdc1c0333d4aff6263d98765a1c0bfcb55e174a`.
- Stock FDW shared library SHA-256
  `7f941055ce7a45212a093fe82679b2c8fde8f2321aac5b6b5ec631049ec6071f`.
- Python 3.12.2, psycopg2 2.9.9, Avro 1.10.2 and PyArrow 20.0.0.
