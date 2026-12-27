# Letting a check of a data file count for 300 seconds · 2026-12-27

`lakehouse.data_validation_max_age` ([spec 23 §6](../../23-reader-reuse.md#checks-of-data-files-that-count-for-a-while--2026-12-27))
lets one check that a cached data file is unchanged and readable stand for later
ones. It is **off by default**, and only a superuser sets it. This receipt times
26 TPC-DS queries at SF10 on the merged build with the setting at 0, the default,
and at 300 seconds.

The sum over the queries of the median of three samples was **106.07 s at 0 and
79.20 s at 300 (−25%)**. A round of the 26 queries sent about 2,500 checks at 0 and at most 2 at 300.
The two arms return the same rows. At 300, 75 of the 78 timed executions found every check they needed
already recorded and the other three sent one each, so this is close to the best case (see "What this does not show").

## Arms

| Arm | Setting |
|---|---|
| Asks (the default) | `lakehouse.data_validation_max_age = 0` |
| 300 s | `lakehouse.data_validation_max_age = 300` |

All else was equal. The other settings of reuse stood at their defaults in both arms,
`lakehouse.table_max_age` and `lakehouse.validation_max_age` at 300 among them.

## Times

| Figure | Asks | 300 s |
|---|---:|---:|
| Sum of the medians | 106.07 s | 79.20 s |
| Sum of the samples, round 1, 2, 3 | 106.31, 106.60, 106.50 s | 79.16, 79.79, 79.12 s |
| Median of the medians | 2.275 s | 1.215 s |
| Ratio per query, geometric mean | | 0.556 |
| Queries with a lower median | | 26 of 26 |
| Queries where every sample is below every sample of the other arm | | 25 of 26 |
| Checks of data files, round 1, 2, 3 | 2,503, 2,507, 2,493 | 2, 1, 0 |

The checks cover the whole server, parallel workers included. The gain differs widely:
11 queries took half the time or less, while q42 (−2%) and q82 (−5%), the two longest, hardly
changed. In q42 the samples of the arms overlap.

The three checks sent at 300 fell in q42 (two) and q82 (one). A read that a check saved does not renew it,
so a file first checked by an earlier query is asked about again after 300 seconds. That fits
these three, but they were not traced.

| Query | Asks, median s | 300 s, median s | Ratio | Checks, median, asks |
|---:|---:|---:|---:|---:|
| 2 | 6.60 | 5.54 | 0.84 | 83 |
| 6 | 2.00 | 0.75 | 0.38 | 77 |
| 10 | 3.05 | 1.08 | 0.35 | 124 |
| 14 | 10.30 | 7.71 | 0.75 | 392 |
| 18 | 2.65 | 1.20 | 0.45 | 105 |
| 22 | 0.62 | 0.43 | 0.69 | 16 |
| 26 | 1.71 | 1.23 | 0.72 | 83 |
| 30 | 2.24 | 1.85 | 0.82 | 78 |
| 34 | 7.56 | 6.83 | 0.90 | 103 |
| 38 | 3.72 | 1.55 | 0.42 | 129 |
| 42 | 16.98 | 16.59 | 0.98 | 39 |
| 46 | 1.97 | 0.81 | 0.41 | 75 |
| 50 | 2.31 | 2.01 | 0.87 | 78 |
| 54 | 2.07 | 1.07 | 0.52 | 82 |
| 58 | 5.40 | 3.31 | 0.61 | 160 |
| 62 | 4.56 | 1.74 | 0.38 | 159 |
| 66 | 0.85 | 0.59 | 0.69 | 31 |
| 70 | 0.19 | 0.04 | 0.22 | 5 |
| 74 | 3.63 | 3.02 | 0.83 | 145 |
| 78 | 5.09 | 4.57 | 0.90 | 102 |
| 82 | 14.91 | 14.21 | 0.95 | 130 |
| 86 | 1.91 | 0.61 | 0.32 | 88 |
| 90 | 0.88 | 0.47 | 0.54 | 29 |
| 94 | 1.18 | 0.27 | 0.23 | 56 |
| 98 | 1.62 | 0.78 | 0.48 | 57 |
| 102 | 2.06 | 0.94 | 0.45 | 75 |

A query's number is that of its file in `scripts/perf/tpcds/queries99`.

## What this does not show

- **A first query, or one after a write.** Each arm ran every query once, unrecorded,
  before the timed samples. A file not checked within the age is asked about as before,
  and any commit of the instance ends every check. The gain in use depends on how often
  queries return to the same files within the age and between commits.
- **Several sessions.** One session ran everything. Its parallel workers did use the checks.
- **Other stores.** The gain depends on how long the store takes to answer one small request.
  Here it was on another host of the same local network.
- **The 77 other queries**, other scales, or the change against an older build. The first arm is
  the merged code with the setting at its default.
- **The stock package.** The fork was timed. On PostgreSQL 17 and 18 the setting saves nothing (spec 23 §6).
- **Wrong results.** Equal digests show that the arms agree, not that both are right. They are taken over
  sorted rows, so they do not cover row order. Queries 18, 26, 58 and 70 return no rows.
- **That the setting is safe for a given deployment.** For at most the age, cached data of a file that was deleted alone,
  or that the store now refuses, may still be served (spec 23 §6).

## Method

- **Build.** `a0cf26585a3c`, release, assertions off, extension 0.13. The PostgreSQL 20 fork, foreign tables.
- **Queries.** q2 and every fourth one after it, to q102, of the 103 files.
- **Order.** One session. Per query: one unrecorded execution in each arm, then three rounds of one timed execution
  in each. The arm that goes first alternates by round and by query.
- **Server.** On a WSL2 workstation, up to 2 workers per gather and 8 in all, `shared_buffers` 128 MB, `work_mem` 4 MB,
  `lakehouse.file_open_server_limit` 4. Its cache of file ranges, shared by the arms, was at its defaults: 512 MB in memory and,
  by the automatic rule, at most 32 GiB on the workstation's local virtual disk. The data was on a storage host of the same local network.
- **Reservation** (RULES §10.2). Granted as quiet from 16:25 to 16:53 UTC; the run took 16:25:00 to 16:38:17 UTC.
- **Seen beside it.** The workstation's log has an entry about every ten seconds and looks only for `rustc`, `cargo`, `cc1`,
  `cc1plus`, `ninja` and CI runners: another server, a test suite, a linker or a script would not appear in it. One entry
  (16:29:16) shows a `cargo` process that this run did not start; the other sessions had confirmed their pause. The workstation's
  1-minute load, the measured server included, was between 0.71 and 3.77. The storage host was read about once a minute: its indexing
  job was not running, its database had 2 connections at every reading, and its 1-minute load, which includes serving this run,
  was between 1.49 and 6.30, the peak at 16:29:05. The JSON record marks the five queries that ran less than a minute before or after
  these two moments: q26, q30, q34, q38 and q42. Without them the sums are 73.86 s and 51.15 s (−31%).

## Cost

RULES §10.1. Priced as one start of the model's reference instance (`r8id.4xlarge`, us-east-1), from the start of
the measured server at 14:55:59 UTC to the end of the run at 16:38:17 UTC. The instance is a reference, not a declared allocation.

| Billed interval | of it, the timed run | Compute, Spot | Compute, On-Demand |
|---:|---:|---:|---:|
| 6,138 s | 797 s | 0.7911 USD | 2.2686 USD |

The interval holds a trial of q3 and q7 just after the start, about 88 idle minutes before the reservation began, and both arms with
their unrecorded executions. Prices are [the model's](../../../../scripts/perf/aws-cost.md). **Missing inputs.** No request is
priced: only the checks of data files were counted, each a ranged GET of one byte, and not the store's other requests. The root
volume, storage, catalog, logs, traffic and taxes are not priced either. One charge covers both arms, so no cost claim is made for either.

All samples are in [the JSON record](data-validation-age-before-after.json), which defines its fields.
