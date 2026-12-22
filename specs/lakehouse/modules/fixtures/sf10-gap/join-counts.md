# SF10 join counts and runtime pruning · 2026-12-21

The [date control](date-coverage.md) showed why the number of selected
dates is insufficient. Sales occupy only part of the calendar. Here
we tested the planner with full counts of sales per key and the actual
key list for each selected year. Each sales table had the same native
estimate for all three years within a run.

[Plan extracts and refresh results](join-counts.zip)

## Candidate with default background maintenance

The columns show join rows with runtime pruning on. Each native plan
used the same refreshed statistics as its paired experiment.

| Sales | Year | Native | Experiment | Actual |
| --- | ---: | ---: | ---: | ---: |
| Store | 1995 | 137681 | 1 | 0 |
| Store | 1998 | 137681 | 5443210 | 5443210 |
| Store | 2001 | 137681 | 5470761 | 5470761 |
| Web | 1995 | 36009 | 1 | 0 |
| Web | 1998 | 36009 | 1421496 | 1421496 |
| Web | 2001 | 36009 | 1432886 | 1432886 |
| Catalog | 1995 | 71766 | 1 | 0 |
| Catalog | 1998 | 71766 | 2851213 | 2851213 |
| Catalog | 2001 | 71766 | 71766 | 2852599 |

Pruning off gave the same join estimates. PostgreSQL floors an empty
estimate at one. All nine pruning-on plans with sizing enabled reported
a completed join bound and the same probe row count as their native
counterparts. For catalog in 1998, pruning reduced the probe from
14,401,261 to 4,783,197 rows. For store in 1998 both modes read all
28,800,991 rows. A completed bound alone does not imply a saving.

## The miss

- Baseline kept native estimates whenever pruning was on. With pruning
  off it matched counts or the floor in eight cases. Catalog 2001,
  last in order, retained 71,853 rows.
- A catalog-only baseline repeat in reverse year order estimated
  2,852,599 for 2001 with pruning off.
- The candidate missed the same last case in both modes. A separate
  run (`quiet`) of the same candidate with autovacuum off in a fresh
  cluster matched all nine counts or floors in both modes.

These four runs did not trace invalidations. The experiment can discard both
summaries on unrelated catalog activity. Order and fresh ANALYZE
samples also matter when interpreting these runs. They cannot identify
the cause of the miss. Keep ordinary maintenance enabled in service.

## Follow-up with targeted relation invalidation

The distinct fixture reproduces a fallback without relying on
background activity. Rename an unrelated foreign table and rename it
back after refreshing both sides. Before the change the join estimate
dropped to 166 instead of 388,574. The fixture also renames each input
in turn and requires the native estimate for those controls.

The additional `targeted` run used the same baseline plus the cumulative
C and header patch through the invalidation change. It followed the
candidate order with autovacuum on. Both pruning modes matched all
nine counts or floors with sizing enabled. Catalog 2001 estimated
2,852,599 rows against 71,730 with sizing off. This run alone cannot
show which invalidations occurred during the earlier runs.

## Reproduction

Local Linux runtime evidence on PostgreSQL 20devel. Baseline and
repeat used source `8c3b03934a991bc992315cb20b67edab36af2805`.
Candidate and quiet added the changes in the three Lakehouse C and
header files here. The archive records SHA-256 of the server and
module, and for the candidate the SHA-256 of the patch produced by
the following command with that baseline checked out and edits applied.

```sh
git diff --full-index -- src/backend/access/lakehouse
```

Use an isolated release build with datalake enabled. Start a fresh
cluster per run. Attach the same four UUIDs and snapshot IDs as the
date control, each with its own server and explicit mapping. Use
bigint for the fields in `inputs`. Check metadata before and after.
ANALYZE with target 100 and a 64 MB Lakehouse budget. For each tested
sales table open a transaction and use the archived session settings.
With sizing on, refresh the sale date key and then the calendar key
and year together. Allow 5,120 MiB of data files per refresh. Follow
the order in `plans`. Set pruning and sizing as recorded and run
EXPLAIN (ANALYZE, TIMING OFF, SUMMARY OFF, FORMAT JSON). Roll back
after each channel. Each record keeps selected fields from the plan.

Check the plans against the prior full sale key counts offline.
For 2001 this uses the TPC-DS Julian day key convention since the
earlier date extract covers only 1995 and 1998.

```sh
python3 -B -m unittest discover -s scripts/perf \
  -p test_native_result_audit.py -k test_join_counts
```

Zero timed samples. Elapsed time, launch accounting and request
counts were not collected. No speed, cost or provider claim. These
isolated serial joins reuse the development snapshots. Held-out
data, refresh overhead and concurrent activity remain unqualified.
