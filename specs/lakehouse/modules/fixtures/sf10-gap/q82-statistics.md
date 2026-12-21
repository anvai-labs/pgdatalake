# SF10 q82 with local statistics · 2026-12-21

The [earlier q82 plans](q82-current.md) left a question about the
store aggregate. Would local statistics correct its estimate? In two
sequences on regenerated data, analyzing the date dimension alone
barely moved it. After analyzing all seven tables, the dynamic plan
estimated even fewer groups.

The [captures](q82-statistics.zip) use one set of new Iceberg pins.
An analyzed database and a fresh one can share a catalog.
Local statistics belong to PostgreSQL relations. A fresh attachment
does not require a second Iceberg namespace. On an existing warehouse,
verify table UUIDs and snapshot IDs on both attachments first. Use
disposable relations for staged ANALYZE. File layout and sampling
coverage can differ across loads.

## Where the estimates change

Query numbers follow the SQL filenames. Each row below gives PostgreSQL
Plan Rows for three nodes on the store branch, in execution order.
The first join matches sales to 1998 dates. The right anti join removes
returned items. The aggregate groups the remaining rows by item and
customer. The first two columns of estimates are parallel plan values.
The aggregate is the final output of grouping, excluding partial nodes.

| Sequence and statistics | Date join | Anti join | Store groups |
| --- | ---: | ---: | ---: |
| 1 dynamic fresh | 56,950 | 17,185 | 41,244 |
| 1 dynamic date only | 56,950 | 17,185 | 41,244 |
| 1 dynamic all | 56,950 | 1,655 | 3,971 |
| 2 dynamic fresh | 56,950 | 17,185 | 41,244 |
| 2 dynamic date only | 57,263 | 17,280 | 41,472 |
| 2 dynamic all | 57,263 | 2,210 | 5,303 |
| 2 recorded all | 57,300 | 2,211 | 5,306 |

The reported Actual Rows per loop for the joins were 1,814,403.33
and 1,633,614.67 respectively across three loops. Do not multiply
parallel estimates by the loop count to recover planner totals.
The final store aggregate produced 4,830,296 rows in one loop.

The dimension contains 73,049 unique date keys, 365 in 1998. Store
sales cover 1,823 distinct non-null dates, 363 in 1998. The year covers
about 0.5% of the dimension but matches 5,443,210 of 28,800,991 sales,
about 19%. Checking the distribution of sales over the filtered keys
matters even when the count of distinct sale dates is accurate.

Both ANALYZE samples got the store sale date count right. Each
sampled 30,000 rows from 23 of 494 store sales files. The ticket
distinct estimates were 114,740 and 119,804 against 2,400,000
distinct tickets in the generated data. The change in the dynamic
estimate after analyzing the six facts is visible at the anti join.
The date join estimate stayed fixed within each sequence between
date-only and full analysis. These are stored statistics. The dynamic
planner can also use manifest metrics. The experiment does not isolate
which statistic caused the anti join estimate to change.

Test a [targeted distinct refresh][refresh] on a separately authorized
UUID-scoped pin before changing planner policy. Measure the ticket and
item estimates on both sides and keep the date join as a separate check.

[refresh]: ../../../08-maintenance.md#41-refresh-clustered-integer-keys

## Execution and maintenance

All seven completed runs matched the earlier PostgreSQL typed digest
and count of 100. The six completed dynamic runs each made 4,254 GETs
carrying 468,092,937 bytes. The completed recorded run made 4,254
GETs carrying 468,869,518 bytes. All seven had zero HEADs.

| Sequence and statistics | Client seconds | Root temp writes |
| --- | ---: | ---: |
| 1 dynamic fresh | 89.53 | 453,400 |
| 1 dynamic date only | 103.75 | 453,295 |
| 1 dynamic all | 24.29 | 404,419 |
| 1 recorded all | incomplete | unknown |
| 2 dynamic fresh | 32.13 | 453,476 |
| 2 dynamic date only | 23.83 | 453,312 |
| 2 dynamic all | 38.61 | 433,798 |
| 2 recorded all | 35.65 | 433,635 |

One instrumented attempt per setting per sequence. Client seconds
include the instrumented temporary heap capture. GETs and response
bytes cover the signed object proxy during that statement, including
planning but excluding preliminary EXPLAINs and REST catalog calls.
Root temp writes count transfers of 8 KiB blocks including descendants.

Each sequence analyzed the seven tables once. Maintenance alone took
14.13 and 12.86 seconds summed across the seven operations, with
4,922 and 4,928 GETs carrying 387,722,182 and 391,689,705 bytes
respectively. Keep this traffic separate from query traffic.

The first recorded attempt failed in a parallel worker during a GET.
The proxy logged upstream disconnects. There is no completed plan,
result, elapsed time or complete traffic ledger for that attempt.
The second sequence used a new database and new samples, with a
75-second pause before each query after the fresh run. The settings
were not randomized. Host load changed between executions. Use these
observations for plan diagnosis only. There is no deployment cost
estimate. Missing inputs include a configured cloud shape, complete
launch intervals and request ledger, dated regional rates, and
storage and network billing assumptions.

## Reproduction

Follow the [q82 setup](q82-current.md#reproduction-notes) at
`e6bccae4bb1af03f00354da5f07a0937dece7d4a`. Use the same generation
and load procedure, catalog FDW, preloaded local server and plan
capture checks. Use a new database per sequence, the same seven foreign
tables throughout that sequence and a new reader connection per query.
Check the current UUIDs and snapshot IDs after each completed capture.

1. Run dynamic on fresh tables. As the mapped table owner set
   `lakehouse.analyze_budget_mb` to 64 and use the default statistics
   target of 100. Run ANALYZE VERBOSE on date_dim and repeat dynamic.
2. Analyze sales then returns for web, catalog and store in that order.
   Repeat dynamic and switch to recorded without another ANALYZE.
   Collect pg_class and pg_stats summaries before each run. Save the
   ANALYZE notices and measure each operation separately.
3. For independent untimed counts, create DuckDB views named for the
   generated tables over their original Parquet files. Execute the SQL
   in domain.json and keys.json with DuckDB 2.0.1 and two threads.
4. The two numbered directories in the zip contain setup, maintenance
   and query records. The first recorded failure is a sanitized summary.
   Verify the saved plans and typed results offline from the root.

```sh
python3 -B -m unittest discover -s scripts/perf \
  -p test_native_result_audit.py -k test_sf10_q82_statistics
```
