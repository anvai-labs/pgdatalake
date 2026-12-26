# The catalog and metadata reuse defaults against asking each time · 2026-12-26

[Spec 23](../../23-reader-reuse.md) keeps a table's catalog answer and lets a
recent check of stored metadata count for up to 300 seconds, and sends the lookups
of one statement together. This receipt times the 103 TPC-DS statements at SF1 and
SF10 on one build, with these defaults and with the three settings that turn them off.

By the sum over the queries of the median of three samples, the defaults took
**58.2 s against 107.0 s at SF1 (−46%)** and **393.3 s against 447.9 s at SF10
(−12%)**. All results are equal between the arms. The medians are of repeated
queries: they show what a session that asks again within minutes gains, and
say little about a first query (see "What this does not show").

## Arms

| Arm | Settings |
|---|---|
| Defaults | `lakehouse.table_max_age = 300`, `lakehouse.validation_max_age = 300`, `lakehouse.catalog_concurrency = 8` |
| Asks | the first two at `0`, the third at `1` |

All other settings were the same in both arms, and the lakehouse ones at their defaults.

Both arms plan with `lakehouse.stats_source = dynamic`. The three settings changed
together, so no share of the gain belongs to one of them. The second arm is
today's code with the reuse turned off, not an older build.

## Times

| Figure | SF1, asks | SF1, defaults | SF10, asks | SF10, defaults |
|---|---:|---:|---:|---:|
| Sum of the medians | 107.0 s | 58.2 s | 447.9 s | 393.3 s |
| Median of the medians | 0.837 s | 0.369 s | 2.294 s | 1.795 s |
| Median planning time after the timed executions | 147.6 ms | 2.3 ms | 151.5 ms | 2.3 ms |
| Ratio per query, geometric mean | | 0.437 | | 0.757 |
| Queries with a lower median | | 103 of 103 | | 101 of 103 |
| Queries where all three samples are lower | | 86 | | 80 |

At SF10 the two others, q9 and q64, are less than 1% slower. In no query were all
three samples of the asking arm the lower ones.

## Requests

Sums over the 103 queries.

| Figure | SF1, asks | SF1, defaults | SF10, asks | SF10, defaults |
|---|---:|---:|---:|---:|
| Load-table requests, first `EXPLAIN` | 505 | 64 | 505 | 162 |
| Load-table requests per execution | 509 | 1 | 509 | 4 |
| Object-store reads per execution | 3,486 | 2,270 | 13,324 | 11,777 |
| of these, checks of data files | 1,499 | 1,504 | 10,306 | 10,316 |

An execution's figure is the mean over the four executions after the `EXPLAIN`, their
planning included. Load-table requests are the leader's; the reads and the checks of data files
cover the whole server, parallel workers included. The settings do not cover data files: the
sums of their checks differ by less than 0.4% between the arms, although single queries
differ by more (q2 at SF10: 62.5 against 83.0). At SF10 these checks are most of what is left. The first `EXPLAIN`
finds many answers kept from the queries before it, since each arm
is one session for the whole pass.

## What this does not show

- **A first query.** The arms share the server's cache of file ranges, so the arm
  that runs a query second finds data the other has just loaded. The first timed
  samples are therefore no comparison: at SF10 they sum to 337.1 s against 243.8 s
  on the 52 queries where the defaults went first, and to 183.3 s against 357.8 s on the 51
  others. The medians hold in both groups (ratios 0.761 and 0.752 at SF10, 0.456
  and 0.418 at SF1). The order affects the store reads per execution too.
- **Other catalogs.** The gain depends on how long the catalog takes to answer. Here the
  catalog and the store were on another host of the same local network.
- **The change's effect against an older release**, or any one of the three settings.
- **The stock package on PostgreSQL 17 and 18.** It has no shared write epoch, so it keeps no
  table answer and asks for each metadata object whatever these settings say (spec 23 §4 and §6).
- **Wrong results.** Equal digests show that the arms agree, not that both are right.
  14 queries at SF1 and 5 at SF10 return no rows.

## Method

- **Build.** `9d2def8dfb93`, release, assertions off, extension 0.10. The PostgreSQL 20
  fork, foreign tables.
- **Order.** `tpcds_sweep.py`, SF1 and then SF10, one session per arm and scale. Per query and
  arm: one `EXPLAIN`, a first timed execution, one unrecorded warm-up, two further
  timed samples, one `EXPLAIN ANALYZE`. The arm that goes first alternates by query.
- **Host.** The server ran on a WSL2 workstation. The load average before the run was 0.35.
- **Disturbance.** At SF10 an indexing job ran on the storage host from about 20:00:43 to
  20:05:49 UTC, and a compiler check was seen on the server host at 19:46:56 and 19:53:37, in
  a log with one entry a minute. The log also lists a `postgres`
  process at 19:48:50 and 19:49:48, during q23, which may have been one of the measured server's own
  workers or another server: the log cannot tell. The JSON record marks the 20 queries whose time
  overlaps the indexing job or the compiler check, a minute added on each side; q23 is among them. Without them the sums are 336.0 s and
  294.2 s (−12%), the geometric mean of the ratios 0.760. No such work was seen during SF1.

## Cost

RULES §10.1. Priced as one start of the model's reference instance (`r8id.4xlarge`,
us-east-1), from 19:15:22 to 20:48:12 UTC, both scales and both arms.

| Billed interval | Logical GETs | Compute, Spot | Compute, On-Demand | Estimated S3 requests | Root volume | Subtotal, Spot | Subtotal, On-Demand |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 5,570 s | 152,179 | 0.7179 USD | 2.0587 USD | 0.0609 USD | 0.0055 USD | 0.7843 USD | 2.1251 USD |

Prices and route are [the model's](../../../../scripts/perf/aws-cost.md). **Missing inputs.** Wire GET, HEAD and LIST attempts were not counted. The stored volume is unknown, so
storage is not priced. Catalog, encryption, logs, control plane, extra IOPS, cross-AZ
traffic and taxes are outside the model. The instance is a reference, not a declared
allocation. One charge covers both arms, so no cost claim is made for either.

All samples are in [the JSON record](catalog-reuse-defaults-before-after.json), which defines its
fields.
