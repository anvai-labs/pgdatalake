# Local qualification controls · 2026-12-13

These are harness and mechanism checks on isolated Linux clusters.
The [archived SF10 comparison](README.md) remains unchanged. No SF10
rerun, timing gain, cloud result or change in defaults is implied.

## P0 · original and translated SQL

On the [four household input](README.md#integer-division-control) with
PostgreSQL 19.0 and DuckDB 1.4.4 (in memory, one thread), the new
[optional rules](../../../../../scripts/perf/tpcds/household-division.json)
made exactly one substitution per query. The shipped q37 and q77 each
returned one PG row and two original DuckDB rows. Each translated DuckDB
query matched the PG row exactly. Replaying the original mismatch with
the translated statement deliberately produced a different digest. The
diagnostic returned an error and no difference rows.

For the pinned rerun, use a fresh output directory for every arm. Keep
`--only 37,77` and the same `--pg-sweep-records` and `--pg-arm` for both
DuckDB runs. First use the default rules, then add
`--rewrites scripts/perf/tpcds/household-division.json`. Check one recorded
substitution per query. Reconcile the complete native typed results before
assigning a cause to the archived count differences.

## P1 · PostgreSQL plan capture

Local PostgreSQL 20devel and lakehouse 1.45, prebuilt binary SHA-256
`af159264332e3d326c625cd6dd503d956dc75d6c59b994543818e22371417470`,
library SHA-256
`4a4004cd1971bb8f88e4698b5b327cd0bc48a7ed3f368a0dd31e03fd7c359e38`.
Use an empty disposable database. The following reproduces the heap
fixture. No remote data, FDW scan or catalog is involved.

```sql
CREATE EXTENSION lakehouse;
CREATE TABLE date_dim AS
  SELECT n d_date_sk, n d_year, n d_week_seq, 12 d_moy, 3 d_dom
  FROM generate_series(1998,2000) n;
CREATE TABLE item AS
  SELECT i i_item_sk, i i_brand_id, 1 i_class_id, 2 i_category_id
  FROM generate_series(1,40) i;
DO $$
DECLARE r record;
BEGIN
  FOR r IN SELECT * FROM (VALUES ('web','w','bill_customer','order'),
                                  ('catalog','c','bill_customer','order'),
                                  ('store','s','customer','ticket')) AS v(t,c,client,k)
  LOOP
    EXECUTE format('CREATE TABLE %1$s_sales AS
      SELECT y %2$ss_sold_date_sk, i %2$ss_item_sk, i %2$ss_%3$s_sk,
             2 %2$ss_quantity, 3.0 %2$ss_list_price, 4.0 %2$ss_wholesale_cost,
             5.0 %2$ss_sales_price, n %2$ss_%4$s_number
      FROM generate_series(1998,2000) y, generate_series(1,40) i,
           generate_series(1,3) n', r.t, r.c, r.client, r.k);
    EXECUTE format('CREATE TABLE %1$s_returns
      (%2$sr_%3$s_number integer, %2$sr_item_sk integer)', r.t, r.c, r.k);
  END LOOP;
END $$;
ANALYZE;
```

With PGHOST pointing at the disposable cluster's private socket, run from
the repository root. Use a private empty OUT directory. The distinct
lock here is for the disposable cluster only.

```sh
for pass in pair diagnostic; do
  python3 scripts/perf/tpcds_sweep.py --dsn 'dbname=postgres' \
    --arm 'default|jit=off' --only 15,82 --pass "$pass" --capture-plan \
    --cohort local --samples-max 1 --cap 10 --retry-cap 10 \
    --lock-file "$OUT/private.lock" --out "$OUT/$pass"
done
```

Both queries returned 40 rows in each pass and matched direct SQL.
Plan and list passes without capture also completed. Traverse `Plans`
under `analyze.document[0].Plan`. The maximum `Actual Loops` on an
Aggregate in each separate instrumented run was as follows.

| Query | Default | Diagnostic, nested loops disabled | Typed multiset digest in both passes |
|---|---:|---:|---|
| q15 | 40 | 1 | `bff2fb229da641eb3749971c83fe37941aa69d0ab91a052192af57e547f15750` |
| q82 | 1 | 1 | `bd344987d1e4f5d74398750a34c9c101cad606f0be0f078025b09685163af253` |

This isolates a repeated aggregate on one small q15 plan. Neither the
observed plan nor the diagnostic switch is a proposed production rule.
q82 needs its own investigation. A timeout carries no completed analysis.

## P2 · completed bounds and validated range reuse

Run `python3 scripts/perf/pruning_cache_probe.py` on an isolated Linux
installation with PGHOST set to its private socket, matching PostgreSQL
tools on PATH, two worker slots available, and the Python fixture
dependencies. The [probe](../../../../../scripts/perf/pruning_cache_probe.py)
uses the existing join data and validating loopback origin. Each cell
has a fresh database, namespace, table IDs and mapping. The first and
repeat SELECT use distinct sessions. A third session instruments the
plan. The instrumented session alone supplies the launch and skip counts.

Stock PG19.0, `1.3-fdw` library SHA-256
`a6b295e3be8d4e47f2bbb0668e12e76b63ec1f936992a5d5d2ee2593c452c0d0`,
PyArrow 20.0.0. One observation per cell and stage. The probe scales
estimates to drive a parallel hash join, fixes metadata reuse off and
keeps the statement cache. Disabling reuse turns off both instance
and private cross-execution retention. Counts cover only successful
fact Parquet GETs at the origin, excluding dimension and metadata requests.

| Join bounds | Reuse | First GETs / bytes | Fresh session GETs / bytes | Files skipped |
|---|---|---:|---:|---:|
| off | off | 52 / 42,756 | 52 / 42,756 | 0 |
| off | on | 52 / 42,756 | 13 / 13 | 0 |
| on | off | 16 / 11,958 | 16 / 11,958 | 9 |
| on | on | 16 / 11,958 | 4 / 4 | 9 |

[Observed rows and traffic](pruning-cache.jsonl). All eight SELECTs
returned `(6, 1566403, 250, 450)`. Each instrumented plan launched two
workers. Warm reuse still makes one one-byte validation per surviving
fact file. Neither a warm cache nor a correct result alone proves pruning.

## Completed timing passes and interrupted proxy pass · 2026-12-13

This [supplement](timing-supplement.csv) joins [cohorts.csv](cohorts.csv)
by ordinal. The analyzed PG input remains the same. SHA-256 of the
later `duckdb-sf10/queries.jsonl` (331 lines) is
`aaadc1d2d6f4700bc95edf7f8e430c68e141438b1173d4b6e6197adc2658545b`.
The `pair2-sf10_fresh/queries.jsonl` SHA-256 is
`24414f546309267188f133130b00d49d55e808a4a1bebb0dfe44676216d3d2e3`.
The interrupted DuckDB run lacks a final snapshot recheck. Keep all
comparisons diagnostic.

* All three timed arms covered 103 ordinals. DuckDB-1 completed 103,
  with 102 dynamic PG pairs and 69 equal counts and digests. Their
  matched totals were 614.211 s PG and 676.892 s DuckDB-1 (0.769×
  geometric mean). DuckDB-4 and DuckDB-16 each had 99 timed PG pairs,
  68 matching. Including the first samples of the three unstable
  DuckDB-4 queries gives 69 matches and 33 differences. Exclude those
  three from comparisons.
* A sorted multiset digest is invariant to output order. q42 and q43
  have no LIMIT and use `stddev_samp`. Check aggregate precision first.
  In a single-thread DuckDB 1.4.4 control, reversing the input changed
  the standard deviation from 29.72496549322763 to 29.72496549322765.
  Substitute ASC then DESC in the following SQL. This isolates a possible
  cause. It does not identify the differing SF10 values. For q69 inspect
  the tied rows at LIMIT 100 with and without a unique tiebreaker.
* The fresh PG arms finished 102 dynamic and 100 recorded. Dynamic q82
  timed out. Recorded q68 and q76 timed out. Recorded q89 exhausted
  temporary disk. Check the temp volume, set a per-process temp limit
  and account for concurrent workers before a bounded retry.

```sql
SELECT stddev_samp(n) FROM (
  SELECT (CASE WHEN i%10=0 THEN 100 ELSE i%3 END)::int n
  FROM range(1000) t(i) ORDER BY i ASC
) s;
```

Only DuckDB-16 has proxy counts, saved separately after timing for q1–22.
Missing cells are unknown. The proxy lines contain no completion status or
digest for the counted execution. PG counts use the analyzed instance ledger.
DuckDB counts include HEAD, whole GET and range GET. LIST was zero. Aggregate
bytes are whole and range payloads plus any PG stream payload. Select the
14-row subset by equal counts and digests on the timed arms.

| q1–22 | PG requests | PG bytes | DuckDB-16 requests | DuckDB-16 bytes |
|---|---:|---:|---:|---:|
| All 22 | 20,641 | 6,134,287,650 | 13,505 | 5,950,750,434 |
| 14 matching timed results | 12,586 | 3,851,140,190 | 6,750 | 3,058,131,458 |

Prioritize q16, q17 and q22 for P2. They have matching timed results and
PG read 3.49×, 4.63× and 10.67× the observed DuckDB-16 bytes. Resolve q19,
q21 and q9 result differences first. Use q1, q3, q6, q8 and q11 as
similar-byte controls. For q15 inspect actual aggregate loops. Similar
bytes alone cannot establish CPU cost or identify a plan defect. Inspect
the pinned files' date bounds and retained row groups before attributing
bytes to layout or runtime pruning. Count a separate four-thread pass
with the same pins before comparing traffic at that width.
