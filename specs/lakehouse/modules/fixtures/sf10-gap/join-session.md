# Reusing one committed pair · 2026-12-21

Can we avoid collecting the same counts in every transaction?
We repeated the [Groups workload](join-reuse.md) with one query
per transaction. Session reuse avoided four pairs of full refreshes
and the associated locks. Native still had the lowest median elapsed
time and backend CPU. Keep both options off by default.

[Plans, refresh rows, lock observations and timings](join-session.zip)

## Five transactions on one connection

- Native used ANALYZE statistics without either option.
- Refresh enabled join sizing and refreshed both sides each time.
- Session enabled join sizing and backend retention. Only the first
  transaction refreshed the two tables.

Median and range in milliseconds over three series per mode. Refresh
sums both calls across the series. Elapsed includes refresh.

| Mode | Refresh | Elapsed | Backend CPU |
| --- | ---: | ---: | ---: |
| Native | — | 3463 (3446–4477) | 1320 (1270–1360) |
| Refresh | 3708 (2746–3728) | 7486 (6581–7656) | 2460 (2450–2540) |
| Session | 555 (529–560) | 4380 (4315–5479) | 1900 (1890–1910) |

Both sizing modes estimated the join rows exactly in all five
analyzed plans. Native estimated 13,771 for each year. After each
analyzed query we counted the backend's granted
`ShareUpdateExclusiveLock` entries on the two input relations.
Refresh held two each time. Session held two for the first year
and zero in each later transaction. Native held zero throughout.
This is a lock observation with one client. It cannot establish
concurrent throughput. Timed transactions ran separately without
plan or lock probes. All 45 result digests matched the earlier
date-range controls.

## Reproduction

Local Linux runtime on PostgreSQL 20devel. Start from
`f88880c6d1ff0446064ff97586e635bd02fd4fba` with the C and header
changes here. The receipt identifies the loaded module and server by
SHA-256. The patch digest covers this command on that base with the
edits applied.

```sh
git diff --full-index -- src/backend/access/lakehouse
```

Use the [Groups setup](join-reuse.md#method), projections and ordered
1998 through 2002 queries. Verify the input pins before and after.
Use one fresh cluster, ANALYZE once and keep autovacuum on. Use a fresh
connection for each series. Set `lakehouse.join_count_session` as
recorded before the series. Inside each explicit transaction use the
recorded local settings with `lakehouse.join_count_estimates` off
for Native and on otherwise. Where required refresh the return date
key and then the calendar key and year together, each with a 5,120 MiB
budget. Commit after each query. This commits the marginal statistics
as well. Later Native series can see those updates. No caches were
flushed between trials.

First collect analyzed plans in the mode order above. Then time
three rounds rotating that order left by one each time. Measure
monotonic nanoseconds and backend user and system CPU ticks around
the series from before the first BEGIN through the final COMMIT.
CPU resolution was 10 ms. The per-transaction refresh interval
surrounds the optional calls and includes client overhead.
Launch, network and request accounting are absent. No provider or
cost claim. Verify results and tables offline with

```sh
python3 -B scripts/perf/test_join_reuse.py
```
