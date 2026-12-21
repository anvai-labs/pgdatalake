# SF10 sales and calendar coverage · 2026-12-21

The [key refresh](q82-distinct.md) left q82's store date join estimate
unchanged. Here the calendar has 73,049 unique date keys. Both 1995
and 1998 select 365 of them. The plans give both years the same row
estimate within each channel and statistics source. No sales matched
1995. In 1998 the store alone sold on 363 dates.

[Comparison by period](date-coverage.csv) ·
[Statistics, plans and counts](date-coverage.zip)

## What explains the estimates

These are isolated inner joins with parallel query disabled. Each
row below covers the whole 1998 join. The last column is an offline
calculation from the sale date sample.

| Channel | Actual rows | Dynamic | Recorded | Histogram |
| --- | ---: | ---: | ---: | ---: |
| Store | 5,443,210 | 137,432 | 137,557 | 5,547,094 |
| Web | 1,421,496 | 35,955 | 35,956 | 1,407,251 |
| Catalog | 2,851,213 | 71,598 | 71,543 | 0 |

For all 84 plans the following calculation reproduces the join's
Plan Rows after rounding to the nearest integer.

```text
non-null sales rows × date scan Plan Rows / 73,049
```

For dynamic use the counted non-null sales rows. For recorded use
pg_class.reltuples times one minus the sampled null fraction.
The calculation is consistent with the equality join fallback in
[selfuncs.c][eq], which uses the larger distinct count in the
denominator when at least one input lacks a common-value list.
This is a numerical check. It does not trace the running binary.
The count of selected dates alone cannot distinguish the two years.

[eq]: ../../../../../src/backend/utils/adt/selfuncs.c

## Where the sample misses sales

The sampled catalog statistics put the first common value or histogram
boundary at key 2,451,400. The last day of 1998 is key 2,451,179.
The sample estimates 105 distinct catalog sale dates. The full count
found 1,835, including 364 in 1998. The offline calculation misses
all twelve catalog months. Absence from sample statistics cannot
establish an empty join.

For each sale date, assign the most common values their stored
frequencies. Divide the remaining non-null probability equally among
adjacent pairs of histogram bounds. Within each pair distribute its
share uniformly among integer keys from low through high, excluding
the common values. A shared endpoint can receive contributions from
both bins. Sum the mass at the selected calendar keys, multiply by
reltuples and round once. This heuristic uses the local statistics
only. Exact key counts serve as a check.

For positive actual counts, Q-error is the larger of estimated over
actual and its reciprocal. A zero prediction gives infinite error.
Report median and maximum separately for annual and monthly predicates.

| 1998 cases | Dynamic | Recorded | Histogram |
| --- | ---: | ---: | ---: |
| 3 annual joins | 39.61 / 39.82 | 39.57 / 39.85 | 1.02 / ∞ |
| 36 monthly joins | 23.97 / 80.05 | 23.97 / 80.05 | 1.09 / ∞ |

The three 1995 controls are outside these ratios. The histogram gave
zero in all three. The shared sample and overlapping predicates limit
generalization. Keep the planner unchanged. Test evidence of coverage
across files before relying on sample bounds. Hold out other snapshots,
scales and query families before any planner experiment.

## Scope and verification

Use the [q82 setup on the shared snapshots](q82-distinct.md) under
the rig lock, with a disposable copy of the fresh attachments. Use
date_dim and store_sales, web_sales and catalog_sales only. Check
the UUIDs, pins, snapshot schema, field IDs and zero delete files
before and after the pass. Use the same database owner for all work.
The receipt identifies the Linux server and module by SHA-256.
Use query file 82 as the source of the sales date equalities and year.
No part of this test measures full q82 execution.

1. Set workers per Gather to zero, JIT off and work_mem to 4 MiB.
   ANALYZE each table once with a 64 MiB budget and target 100.
   Capture pg_stats for each sale date column.
2. Verify the calendar count equals its distinct non-null key count.
   Collect keys for 1995 and 1998. Count sales by key independently
   of the join. Check against the completed SQL joins grouped by year
   and month. Both queries are in the receipt.
3. Collect EXPLAIN in JSON format for both years and each 1998 month
   with dynamic then recorded statistics. Keep selected plan fields.
   Each predicate has one plan per mode and channel. In the CSV,
   month 00 denotes a year. Active counts dates with sales.
4. Verify the saved observations offline from the repository root.

```sh
python3 -B -m unittest discover -s scripts/perf \
  -p test_native_result_audit.py -k test_date_coverage
```

The first wait for the rig lock expired before setup. The next wait
succeeded. The receipt gives client seconds for each ANALYZE, count,
calendar read and EXPLAIN, including connection and session settings.
This single local pass has no speedup or cost claim. Full origin
traffic, cloud resource shape, launch intervals, storage and network
assumptions and regional rates are missing. CPU per completion and
mixed-load measurements remain open.
