# Collecting counts during full reads · 2026-12-22

Can we avoid a separate refresh when the application already reads
the keys? On these local Linux SF10 inputs, capture gave the same
five exact join estimates as refresh. It avoided the refresh locks.
It did not beat either alternative on median elapsed time. Leave it
off by default.

[Plans, locks, sums and timed series](join-capture.zip)

## Six transactions per connection

Each series began with the same two application reads.

```sql
SELECT sum(sr_returned_date_sk) FROM store_returns;
SELECT sum(d_year), sum(d_date_sk) FROM date_dim;
```

- Native disabled sizing and retention.
- Refresh enabled sizing and retention and refreshed both sides
  after the reads, before the first commit.
- Capture enabled sizing and retention and set
  `lakehouse.join_count_capture` locally for the two reads.
  The date key precedes the year in the table.

Each of the next five transactions ran one ordered Groups query.
Median and range in milliseconds over three series per mode.
Initial covers the first transaction including any refresh.
Elapsed includes all six transactions.

| Mode | Initial | Elapsed | Backend CPU |
| --- | ---: | ---: | ---: |
| Native | 539 (537–546) | 4067 (3905–4075) | 1470 (1460–1510) |
| Refresh | 1075 (1067–1103) | 5009 (5007–6238) | 2100 (2030–2230) |
| Capture | 1586 (570–1592) | 5537 (4569–5732) | 2080 (2020–2090) |

All sums agreed. All 45 timed query digests matched the original
date-range controls. In separate analyzed plans, Native estimated
13,855 join rows each year against 314,996 to 557,993 actual.
Only Refresh held granted ShareUpdateExclusiveLock entries on the
inputs at the end of the initial work, one per table. No such locks
appeared after the subsequent queries. One client cannot establish
concurrent throughput. The wide initial range for Capture limits
what we can attribute to collection. No request tracing or provider
comparison was made here.

## Reproduction

Use the [session procedure](join-session.md#reproduction), including
its Groups projections, pins, ANALYZE, refresh budgets, CPU accounting
and fresh connections. Start at
`4fb8a55d9f4c64938a803aa1da7ba2baed0666fb` with the C and
header delta from this change applied to that base. The measurement
predates the rebase over #528. Apply just the three changed source
files' diff to the original base, keeping the original unrelated
declaration in the header. The archive records SHA-256 of the server,
loaded module and output of the following command before staging.

```sh
git diff --full-index -- src/backend/access/lakehouse
```

Set the temporary file limit to 256 MB. Use the settings recorded
in the archive with sizing and session reuse as above. Include the
initial transaction and capture setting check in each series.
First collect analyzed query plans and lock observations in table
order. Then run three timed rounds without those probes, rotating
the mode order left once per round. Keep the same cluster. Refresh
commits marginal statistics that later series can see. Cache state
can also carry over. Replay offline from the repository root.

```sh
python3 -B scripts/perf/test_join_reuse.py
```
