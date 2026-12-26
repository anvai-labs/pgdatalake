# SF10 comparison audit · 2026-12-13 UTC

This is a projection of an existing development run plus separate
local controls. No SF10 query was rerun. These numbers select experiments.
They do not qualify a deployment, a scheduling model or a speedup.

## Historical inputs

* `pair1-smoke10`, wsl2-dev, 2026-12-13 14:13:25 UTC, PostgreSQL build
  `2c0981d52627d2b9259daf7b0b173ec1d7fc88c5`, package SHA-256
  `fab91de2236a75eb5a7376eff12394a09215e411b01ee3d295f05d36a68df4d5`.
  Dynamic has one successful timed observation per completed query, zero
  warmups. Recorded completed 103. The two PG arms agree on all 102
  comparable digests.
* `duckdb-sf10`, Python, `duck4` and `duck16`, three samples per
  successful query per arm. Selected input SHA-256 values below cover
  the original `queries.jsonl` lines including newlines in file order.
  Keep lines whose query value contains dynamic or recorded for PG
  (103 lines), and duck4 or duck16 for DuckDB (206 lines). Exclude the
  in-progress single-thread arm. The original plans and logs stay on
  the rig. The selected lines identify inputs for owners of those logs.

```
PG    986a9c5d3219d23ca57fa05786c197b9a0918daaaf8aee3504f8d97c47ceccdd
Duck  6731b779395606aac12c7aa994e036efa1134204fdcdba0ea759cf957ec7ba0b
```

[Projected observations](cohorts.csv) join the sweep ordinals, which can
differ from template numbers. Take status, p50 seconds, rows and digest
from dynamic and duck4, and p50 from duck16. Both DuckDB arms have the same
statuses and agree on rows and digest on successes. Failed queries have no
eligible time even when a sample has a digest. The archive has no comparable
DuckDB request ledger for these arms. A configured thread count and PG
worker plans do not establish equal CPU consumption or simultaneous width.

| Diagnostic subset | n | PG s | DuckDB s | Ratio of sums | Geometric mean of ratios |
|---|---:|---:|---:|---:|---:|
| Timed, 4 threads | 99 | 795.588 | 355.887 | 2.236 | 1.895 |
| Timed, 16 threads | 99 | 795.588 | 248.966 | 3.196 | 2.672 |
| Same rows and digest, 4 threads | 68 | 605.770 | 232.456 | 2.606 | 1.970 |
| Same, excluding q15 | 67 | 422.677 | 220.993 | 1.913 | 1.910 |

Dynamic q82 timed out. DuckDB q42, q43 and q69 reported RESULT_MISMATCH.
Of 31 differences among timed pairs, q37 (1216 vs 1538) and q77 (11 vs
15) differ even in row count. The other 29 require typed comparison.
q9, q21, q61 and q94 are among those 29. Check query translations too.
For example the q22 DuckDB record rewrites division to integer division.
A matching multiset digest alone cannot verify ordering or snapshot identity.

## Replay from this directory

```python
import csv
from statistics import geometric_mean

with open("cohorts.csv", newline="") as source:
    rows = list(csv.DictReader(source))
assert sorted(int(r["q"]) for r in rows) == list(range(1, 104))
pg = [r for r in rows if r["pg_status"] == "ok"]
timed = [r for r in pg if r["duck_status"] == "ok"]
same = [r for r in timed if r["pg_digest"] and r["pg_digest"] == r["duck_digest"]
        and r["pg_rows"] == r["duck_rows"]]
for cohort, field in [(timed, "duck4_s"), (timed, "duck16_s"), (same, "duck4_s"),
                      ([r for r in same if r["q"] != "15"], "duck4_s")]:
    a = [float(r["pg_s"]) for r in cohort]
    b = [float(r[field]) for r in cohort]
    print(len(a), *(round(v, 3) for v in
          (sum(a), sum(b), sum(a)/sum(b), geometric_mean(x/y for x,y in zip(a,b)))))
assert len(pg) == 102 and all(int(r["sql_loads"]) == int(r["plan_loads"])
                             + int(r["recorded_sql_loads"]) for r in pg)
print([round(sum(float(r[k]) for r in pg)/1000, 1)
       for k in ("exec_ms", "scan_ms", "fact_with_date_ms")])
```

The last line gives 878.8, 417.5 and 334.4 seconds. These use the separate
dynamic `EXPLAIN ANALYZE` run. Sum `execution_ms` for the first. For the
second sum foreign scan `actual_total_ms` once per parallel-aware scan
and times `actual_loops` otherwise. The third restricts that estimate to
`*_sales`, `*_returns` and `inventory` in queries listing `date_dim`.
Overlapping nodes, imbalance and rescans make this approximate. Co-occurrence
does not prove an eligible join. For q22 the timed `execution.server_origin`
reports 12 whole and 660 range GETs (67,811 and 451,705,219 bytes). The
leader's corresponding counts are 12 and 175. Never add the two ledgers.

## Integer division control

The [schema](../../../../../scripts/perf/tpcds/ddl.sql) uses bigint for
`hd_dep_count` and integer for `hd_vehicle_count`. The archived PG filters
have a bigint quotient and the duck4 records show no rewrites for
[q37](../../../../../scripts/perf/tpcds/queries99/query37.sql) or
[q77](../../../../../scripts/perf/tpcds/queries99/query77.sql).
Test the original SQL once in disposable PostgreSQL 19.0 and once in
single-threaded in-memory DuckDB 1.4.4. In an additional DuckDB arm change
only the division between these columns to `//`. Keep the original arm.

Use one customer, store and date (keys 1, Williamson County, year 2000,
day of month 1). Give all households buying potential `1001-5000`.
Use household keys 1 through 4 with typed (dependents, vehicles) pairs
`(3,2)`, `(4,2)`, `(3,0)`, `(NULL,1)` respectively. Give each household a
single ticket numbered by its key joined to those same three dimensions.
Insert 15 sales per ticket for q37 and one per ticket for q77.

| Query | PG tickets | DuckDB original tickets | DuckDB integer division tickets |
|---|---|---|---|
| q37, threshold > 1.2 | 2 | 1, 2 | 2 |
| q77, threshold > 1 | 2 | 1, 2 | 2 |

Ticket lists ignore order. In both cases the original DuckDB expression
admits 3/2 and PG truncates it to 1. The adjusted result rows matched PG.
This isolates a semantic difference on a synthetic input. Rerun both arms
at the SF10 pin before attributing any of the historical row differences.

## Local runtime controls

PostgreSQL 19.0, Linux x86-64, private disposable cluster, one backend,
one observation per setting. Run each SELECT both directly and with
`EXPLAIN (ANALYZE, BUFFERS, VERBOSE, FORMAT JSON)`. For the first pair
toggle `enable_material` off then on. For the last leave it on and
set `work_mem` to 4MB then 64MB.

```sql
SET jit = off;
SET enable_hashagg = off;
SET max_parallel_workers_per_gather = 0;

SELECT count(*) FROM generate_series(1,80) f(n)
LEFT JOIN (SELECT i % 29 AS k, sum(i::numeric) AS s
           FROM generate_series(1,12000) g(i) GROUP BY 1) b ON b.s > f.n;

SELECT sum(b.s) FROM generate_series(1,80) f(n)
LEFT JOIN LATERAL (SELECT sum(i) AS s FROM generate_series(1,f.n) g(i)) b ON true;

WITH w AS MATERIALIZED (SELECT i,repeat('x',128) pad FROM generate_series(1,100000) i)
SELECT (SELECT sum(length(pad)) FROM w),(SELECT sum(i) FROM w);
```

| Control | Output in both runs | Observations in setting order |
|---|---|---|
| Independent inner | 2320 | Inner Aggregate and Sort each 80 → 1 loops. Materialize ran 80 times when enabled. |
| Dependent inner | 88560 | Inner Aggregate ran 80 times in each. |
| CTE read twice | 12800000, 5000050000 | Root temp blocks read/written 1783/1783 → 0/0. Root includes all child operations. |

## Filtered CTE rescans

A materialized CTE stores the producer's rows. Each scan can still
reapply its own filter after a rewind. To isolate this work, keep both
key sets at ten rows and vary how many keys coincide. Compare filtering
on every pass with storing the filtered rows in a second CTE.

Local runtime on stock PostgreSQL 19.0 (Homebrew, macOS arm64, 8 KiB
blocks), no extension required. Server executable SHA-256
`97be0c5fd424d252875fc16016884727388c12aa57d3d4a00021d90ebec8c5a9`.
Use a fresh session with default settings apart from the following.
Discourage hash and merge joins to study the nested loop in isolation.

```sql
SET jit = off;
SET max_parallel_workers_per_gather = 0;
SET enable_hashjoin = off;
SET enable_mergejoin = off;
SET work_mem = '64kB';

WITH years AS MATERIALIZED (
  SELECT i AS k, i % 10 AS channel FROM generate_series(1, 100000) g(i)
), selected AS NOT MATERIALIZED (
  SELECT k FROM years WHERE channel = 0
), common_keys AS MATERIALIZED (
  SELECT a.k FROM generate_series(1, 10) a(k)
  JOIN generate_series(1, 10) b(k) ON a.k = b.k + 5
)
SELECT count(*), sum(s.k)
FROM common_keys c LEFT JOIN selected s ON s.k = c.k * 10;
```

Replace the offset in `b.k + 5` with 10, 9, 5 and 0. For each offset,
run as shown and then change only `selected` to `AS MATERIALIZED`.
Run each SELECT directly and with
`EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, SUMMARY OFF, FORMAT JSON)`.
Repeat with `work_mem = '64MB'`. Check for a nested loop left join
with `common_keys` outside. At both budgets the two forms returned the
same count and sum. The last two columns are root temporary blocks
read/written at 64 kB. At 64 MB all four counters were zero in every
pair.

| Offset | Count | Sum | years loops¹ | Inline I/O | Stored I/O |
|---:|---:|---:|---:|---:|---:|
| 10 | 0 | NULL | 0 / 0 | 0/0 | 0/0 |
| 9 | 1 | 100 | 1 / 1 | 171/390 | 171/407 |
| 5 | 5 | 400 | 5 / 1 | 1051/391 | 243/408 |
| 0 | 10 | 550 | 10 / 1 | 2151/391 | 333/408 |

¹ Actual loops of the CTE Scan on `years`, inline / stored, at both
budgets. Each executed loop returned 10,000 rows and removed 90,000 by
filter. With ten matches the inline scan thus examined 1,000,000 rows.
The stored form examined 100,000 there and scanned the 10,000 rows of
`selected` ten times. With no matches both forms skipped the inner scan.
With one match storage saved no scan and added 17 temporary block
writes at 64 kB.

Count filtered work separately from producer executions. A decision
to buffer needs evidence about repeated demand and spill risk. This
control measures neither remote reads nor a latency gain.

## Local FDW and loopback catalog fixture

Stock `1.3-fdw`, `anvai_lake_fdw.so` SHA-256
`a6b295e3be8d4e47f2bbb0668e12e76b63ec1f936992a5d5d2ee2593c452c0d0`.
Use [parallel_window_probe.py](../../../../../scripts/perf/parallel_window_probe.py)
at `3b22e88fa60`, `probe` with capacity and validated both false, a fresh
database and directory, and a control callback. The fixture creates an
analyzed unbound `events` relation (12 × 40,000 rows). In that callback
set `lakehouse.reuse_metadata=off`, `max_parallel_workers_per_gather=0`
and `plan_cache_mode=force_generic_plan`. For each `lakehouse.stats_source`
below clear `traffic` before each statement, execute, fetch and count
successful responses where path equals `route`. Use `SELECT sum(score)
FROM events` for Q. Deallocate between arms. Every completed SELECT or
EXECUTE returned 115199760000.

| Mode | EXPLAIN Q | Q | PREPARE t AS Q | First EXECUTE t | Second EXECUTE t |
|---|---:|---:|---:|---:|---:|
| dynamic | 1 | 2 | 0 | 2 | 1 |
| recorded | 0 | 1 | 0 | 1 | 1 |

The CSV loads are `catalog_load_table_gets` for dynamic EXPLAIN, dynamic
timed SQL and recorded timed SQL. The [sweep](../../../../../scripts/perf/tpcds_sweep.py)
resets counters after EXPLAIN and submits SQL afresh. The separate
fixture shows the extra lookup disappears on generic-plan reuse.
This tests one static table. It cannot establish safety across ref movement,
permission changes or stale statistics.
