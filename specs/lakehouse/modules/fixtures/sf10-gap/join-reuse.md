# Reusing join counts across five return queries · 2026-12-21

The [single-query study](join-holdout.md) found refresh work and lock
waits. Here one transaction asks five annual questions against the same
two pins. A single pair of refreshes can serve all five. The experiment
remains off by default. There is no reuse of summaries across commits.

[Plans, reference rows and timings](join-reuse.zip)

## Finding a plan change

We screened 1999 store returns by ticket, customer, item, ticket and
item together, and customer and store together. We ordered by the same
keys, with and without LIMIT 100. We compared GROUP BY with count(*)
to SELECT DISTINCT. The three modes were

- Native, using ANALYZE and no refresh.
- Distinct, refreshing marginal statistics with join counts disabled.
- Counts, refreshing with join counts enabled and keeping them on.

On the baseline all ten grouped plans in Counts missed the 555,503
row estimate. PostgreSQL adds a grouping entry to the range table.
The join hook rejected that entry. The ten SELECT DISTINCT plans in
Counts estimated 555,503. We selected item with LIMIT 100 after this
screen, so the workloads below are exploratory.

Items asks for the first 100 distinct item keys on the baseline.
Groups asks for the first 100 keys and their return counts on a build
that admits ordinary grouping. Each workload covers 1998 through 2002
in order. Compare modes within a workload. The queries, ANALYZE samples
and binaries differ between workloads.

For both workloads the five Counts plans estimated all five join sizes
correctly. They used one hash aggregation batch followed by a top-N
sort. Both controls sorted the join output with an external merge.
Across five analyzed plans per mode, the root nodes reported 3,744
temporary blocks written in each control and zero in Counts. The hash
join remained. The limit can stop consumption of sorted output early.
We checked the completed join below the blocking step, not group counts
above it.

## Did five queries repay the refresh?

No consistent elapsed benefit emerged. In Groups, Counts beat Native
in two of three trials but used more backend CPU in every trial.
Each Native trial there included a query taking over 1.6 seconds.
The reason is unknown. In Items, Counts took longer than Native in
all three trials. Avoiding temporary writes alone is insufficient to
recommend enabling the estimator.

Median and range in milliseconds for three transactions per row.
Elapsed includes refresh where applicable, planning, result transfer
and rollback. CPU covers the PostgreSQL backend over that workload.

| Work | Mode | Refresh | Elapsed | CPU |
| --- | --- | ---: | ---: | ---: |
| Items | Native | — | 3414 (3390–3426) | 1240 (1240–1250) |
| Items | Distinct | 498 (465–509) | 4885 (3818–4977) | 1350 (1300–1350) |
| Items | Counts | 541 (539–543) | 4082 (3994–5028) | 1550 (1530–1600) |
| Groups | Native | — | 4386 (4351–4386) | 1250 (1240–1250) |
| Groups | Distinct | 502 (490–502) | 3931 (3927–3969) | 1320 (1310–1380) |
| Groups | Counts | 541 (525–560) | 4262 (4205–5149) | 1620 (1620–1720) |

## Method

Local Linux runtime on PostgreSQL 20devel. Use a release build at
`fb1b2d0887d0469d88643ed99907b8672c0a8181` for the two screens
(`screen` for grouping and `distinct` for SELECT DISTINCT) and Items.
Groups adds the change to fdw_join_counts.c here. The archive records
SHA-256 of the server and module. The patch digest for Groups covers
the output of this command on the measured base with that edit applied.

```sh
git diff --full-index -- src/backend/access/lakehouse
```

1. Start a fresh private cluster for each archive member. Use the
   [same setup](join-holdout.md#method-and-limits) with just the two
   recorded tables and their bigint projections. Verify the pinned
   metadata before and after. Keep pruning on and parallel query off.
   Use the archived settings with the mode overrides above.
2. For each mode open a transaction. When refreshing, call
   `lakehouse.refresh_distinct` once for sr_returned_date_sk and once
   for d_date_sk and d_year together, in that order. Allow 5,120 MiB
   per call. Roll back after the series. Screen with plain JSON
   EXPLAIN in the recorded order. Each screen repeats its mode's
   refresh record alongside the ten plans.
3. For each workload first check that the calendar keys for each year
   form a contiguous unique interval. Count matching fact rows and
   obtain the ordered results using BETWEEN without a join. Then run
   each mode with EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, SUMMARY OFF,
   FORMAT JSON). The archive retains selected fields. Plans were
   collected separately from timed executions.
4. Time fresh connections after transaction setup, with automatic
   preparation disabled. Rotate Native, Distinct, Counts left by one
   per trial. Keep the same cluster without clearing caches. Measure
   monotonic nanoseconds from just before refresh or the query loop
   through rollback. Read backend user and system ticks at 100 Hz
   resolution. Compare all 90 result digests against the range controls
   using SHA-256 over compact JSON row arrays. Replay offline with

```sh
python3 -B scripts/perf/test_join_reuse.py
```

This is one serial client. The refresh locks last through all five
queries. Longer transactions could increase contention. Launch and
request accounting are absent. No cost or provider claim.
