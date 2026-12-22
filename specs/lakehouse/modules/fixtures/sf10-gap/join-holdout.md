# Return joins and concurrent refresh · 2026-12-21

The [sales test](join-counts.md) used three years and one dimension.
This check holds out return facts, different years and a household
predicate from that experiment. It reuses the SF10 installation and
calendar pin. It does not test a new scale or an independent deployment.

**Keep join counts opt-in.** Estimates improved on the date joins, but
all 36 plans used hash joins. A full refresh before one query added
substantial work. Two refreshers on the same inputs queued even with
join sizing off. The next comparison should test whether a better plan
repays collection and planning over several queries per refresh.

[Plan extracts, grouped keys and wave measurements](join-holdout.zip)

## Cardinality and planning

Each mode ran 12 analyzed plans. We joined each of store, web and
catalog returns to the calendar for 1999, 2002 and 2005. Store returns
also joined household demographics for 0, 2 and 9 dependents.

- Native used ANALYZE statistics and no refresh.
- Distinct used refreshed statistics with join sizing off.
- Counts used the same statistics with join sizing on.

For the nine nonempty joins, Q-error is the larger of estimated over
actual and its reciprocal. The three empty joins were all for 2005.
Counts estimated one for each, PostgreSQL's floor. Native and distinct
gave each of those joins the same estimate as the two nonempty years
of that channel. For example, store returns had 555,503 matches in
1999, 555,033 in 2002 and none in 2005. Native estimated 13,739 in
each case. Household estimates were already close. Native estimated
277,690 for each value against 277,372 to 277,587 actual matches.

| Mode | Median Q-error | Max | Planning ms, median (range) |
| --- | ---: | ---: | ---: |
| Native | 40.11 | 40.51 | 0.1375 (0.101–0.285) |
| Distinct | 39.71 | 40.11 | 0.1245 (0.098–0.167) |
| Counts | 1.00 | 1.00 | 0.7705 (0.600–1.325) |

Planning times span 12 different statements per mode, one observation
per statement. Order was fixed. No timing inference for a single query
follows from this distribution. All probe scans reported a completed
bound. We verified join rows separately by summing grouped return counts
over each selected non-null dimension key, preserving multiplicity.

## One query per transaction

The primary worker queried 1999 store returns. Solo ran it alone. Mixed
added a native 2002 web returns reader. Same ran two primary workers
in the same mode on the same tables. A worker in distinct or counts
mode refreshed both sides before its query. Distinct collected with
sizing off in these timed waves. Neither the timed queries nor the
lock monitor traced estimator use. The mode records the requested
setting. The plans above were collected separately.

Elapsed covers the first worker start through the last rollback.
Backend CPU per completion sums each worker's user and system CPU
and divides by completions in that wave. Values in ms are medians
with minimum and maximum in parentheses for three waves. The solo
native row gives both available observations as a range only.

| Load | Mode | Elapsed ms | CPU ms per completion |
| --- | --- | ---: | ---: |
| Solo | Native | (562–1574) | (180–190) |
| Solo | Distinct | 1043 (1035–1069) | 310 (300–320) |
| Solo | Counts | 1071 (1068–1093) | 350 (340–350) |
| Mixed | Native | 620 (556–1555) | 130 (125–140) |
| Mixed | Distinct | 1046 (1024–1054) | 180 (180–190) |
| Mixed | Counts | 1116 (1092–1160) | 205 (200–220) |
| Same | Native | 557 (554–563) | 195 (190–195) |
| Same | Distinct | 2138 (2102–3140) | 315 (310–325) |
| Same | Counts | 2146 (2142–2183) | 345 (330–345) |

- Solo refresh took 497 ms (485–511) for distinct and 549 ms (536–550)
  for counts. The measurements include SQL and client round trips.
- Mixed completed two queries per wave. Completions per second were
  3.22 (1.29–3.60) native, 1.91 (1.90–1.95) distinct and 1.79
  (1.72–1.83) counts. The native web reader finished in 326 ms
  (313–366) alongside counts. These are short bursts. Large native
  variation and the small sample preclude a general speed claim.
- All six same-table refresh waves sampled a waiting
  `ShareUpdateExclusiveLock` on store returns. No other wave sampled
  one there. Polling can miss short waits. The lock survives through
  the query until rollback. Both refresh modes take it.
- All 44 recorded queries matched the independent count and key sum.
  A result writer error lost the first solo native measurement after
  execution. We restarted in a fresh cluster and skipped that slot,
  leaving 26 recorded waves. We cannot verify the lost result.

## Method and limits

Local Linux runtime on PostgreSQL 20devel at
`bccbf97fd71f323e5424fb6927f0dc8b5f5f8d23`. The archive identifies
the release server and loaded module by SHA-256. Follow the
[attachment procedure](join-counts.md#reproduction) using the five
pins and bigint projections in `plans.json`. Check snapshot metadata
before and after each pass. Use a fresh cluster for plans and another
for timing. ANALYZE each table with target 100 and a 64 MB budget.
Use the archived settings with the mode overrides above. Keep runtime
pruning and autovacuum on. Caches were not cleared between statements.

1. For each case collect full key counts including NULL and selected
   dimension pairs. Run the native queries first. Roll back and start
   a transaction with sizing on. Refresh the fact key then the dimension
   key and filter together. Allow 5,120 MiB of data files per refresh.
   For each value run distinct then counts. Use the stored SQL with
   EXPLAIN (ANALYZE, TIMING OFF, SUMMARY ON, FORMAT JSON).
   Roll back after the case.
2. For timing use fresh local psycopg 3.3.9 connections with automatic
   preparation disabled. Run solo, mixed then same. Rotate native,
   distinct, counts left by one place each trial. Begin and configure
   each transaction before a thread barrier. Record monotonic ns at
   start, after refresh, after fetching the aggregate and after rollback,
   relative to the earliest worker start. Sample backend CPU ticks
   around the barrier and workload at 100 Hz resolution. This excludes
   client and monitor CPU. Poll pg_locks in a separate session with
   10 ms sleeps. The archive counts observations of waiting locks,
   not distinct wait events. Check the results offline with

```sh
python3 -B scripts/perf/test_join_holdout.py
```

Launch intervals, request totals and network charges were not collected.
No cost or provider claim. This leaves sustained mixed workloads,
additional scales and independent snapshots open.
