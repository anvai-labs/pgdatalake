# Q4 consumer counts and separate FDW controls

[Observation record](q4-consumers.json) · 2026-12-27 · local diagnostic

## Native SF10

Use [query file 4](../../../../scripts/perf/tpcds/queries99/query4.sql)
and the five tables named in the record on the existing PG19 native
heap copy. Before and after the experiment, the live Iceberg snapshot
IDs and metadata location digests matched the load record and the
[pinned input receipt](../fixtures/stock-native-inputs-sf10.json).
Input row counts matched. This checks load provenance and row counts,
not fresh content equality. No extension hook is required for this arm.

The record is a compact extraction of plans and grouped counts. Use
the recorded settings. Plain EXPLAIN captured the default plan. For
actual counts use EXPLAIN with ANALYZE, BUFFERS, FORMAT JSON, TIMING OFF
and SUMMARY OFF, with enable_nestloop off for the diagnostic only.
The diagnostic hash joins and the default nested loops are different
plans. Do not attribute the measured loops to the unexecuted plan.

For the analyzed control, store the exact UNION ALL producer in a
temporary table, ANALYZE it and wrap a select of all its columns in
a materialized CTE of the original name. Keep the original query body.
Repeat both arms. This changes producer costs as well as statistics.
No causal isolation or latency claim follows.

- Each groups row holds channel, year, rows, distinct customer IDs
  and rows with a positive total. Check uniqueness within each pair.
- The filter ladder explains a single scan of the explicitly materialized
  original producer. In order use no filter, channel only, year only,
  both and both with positive total. The last rung is a diagnostic.
  Q4 actually tests positivity only for 1999.
- Default entries give plan rows by alias. Diagnostic entries give
  actual rows and loops. The four final counts give estimated rows for
  the original and analyzed controls, then actual rows for each at the
  last join before sorting and limiting. The ordinary plan predicts
  one match. The analyzed control predicts 749. Both diagnostics
  produce 637 before LIMIT.
- For overlap join each channel's 1999 positive groups to all its 2000
  groups by customer ID. Intersect the three customer sets. Count all,
  catalog growth above store, catalog growth above web and both.
  The first 100 ordered customer IDs from this separate formulation
  matched the query body on the stored groups. Only the final count
  was checked against the original instrumented join.

The fall from 4,756,747 estimated groups to 119 per channel and year
matches two 0.005 defaults. The positive filter gives 40. Compare
308,319 actual store and 105,004 web first-year rows. Supplying file
statistics cannot by itself establish these derived populations.

## Separate synthetic FDW controls

These are archived work counters from a local stock PG19 reader lab,
independent of SF10. They illustrate mechanisms. They are neither
portable thresholds nor a reproducible performance baseline. The full
generator, binary and raw plans are outside this record. Use recorded
statistics, reuse scope off, serial planning and 1 MiB work memory.
All executed query results were compared to matching heap queries.

Each of two pins has a materialized source of 78,910 or 78,919 rows.
A grouped self-join produces 128 or 112 pairs. A left join reads a
filtered consumer of the same source, which emits 6,957 rows per pass.
Replay arms give ordinary settings, nested loops discouraged, then
ordinary nested loops with the lakehouse guard off. Fields are filtered
consumer loops, whole-plan temporary blocks read, fixture requests and
response bytes. The first pin changes from 36,992 to 289 temporary
blocks with the same network counters. Each foreign scan ran once.

For lookup, eight sorted outer keys probe a million-row local dimension
with a primary key. Arms allow and discourage nested loops, both with
the guard on. Fields are dimension scan type, loops, local hits plus
reads at that node, fixture requests and response bytes. Buffer accesses
are 25 versus 4,425. These are not physical device read counts.

The [PostgreSQL observer](pg19-scan-shadow.md) compares a supplied
manifest bound with planner rows on the two synthetic inputs.

## Offline check

```sh
python3 -B -m unittest discover -s scripts/perf -p test_q4_consumers.py
```

This checks the archived relationships and query digest. It does not
run SQL, prove adapter behavior or satisfy 08d gate 4.
