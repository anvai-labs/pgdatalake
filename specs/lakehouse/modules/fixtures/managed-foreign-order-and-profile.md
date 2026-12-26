# Managed and foreign faces in both orders, and a CPU profile · 2026-12-26

[The receipt of 2026-12-24](managed-plain-scans-and-sub-plans.md) ran each
query in one order of the two faces, and left open whether its slower managed
queries are slow. This receipt repeats ten of its 30 TPC-DS queries at SF10:
run A in the opposite order for all ten, run B on a later build. It then profiles
three queries.

Turning the order around accounts for less than half of the lag. On one build the
geometric mean of the ten ratios of medians is 1.24× in the first order and
1.03× in the other, 1.13× over both. The samples after the warm-up, which the
order touches least, say the same: 1.16× and 1.13×. So on that build the managed
face is 13 to 14% behind on these ten queries (medians and later samples, over both orders). On the later build of run B it is
1.06× by medians and 1.07× by later samples. Why it is less there is not
known: the build, the day and the load of the host all differ. The profile suggests a
cause for what is left. Every digest is equal on both faces and in all three runs.

## Times

Geometric means over the ten queries, managed over foreign:

| Run | Medians | First samples | Samples after the warm-up |
|---|---:|---:|---:|
| 2026-12-24 | 1.24× | 1.32× | 1.16× |
| Run A, same build, order turned around | 1.03× | 0.95× | 1.13× |
| Run B, later build, each face first on five queries | 1.06× | 1.11× | 1.07× |

A median means something else in run B. For the face that goes first, the first
execution is usually the slowest, as it loads caches. With two samples the median is their mean, so half of it is
that first execution. With run B's three samples it mostly drops out. Compare
the runs by the last column.

Per query, the ratio of medians / of the samples after the warm-up, with the face
that ran first in brackets:

| Query | 2026-12-24 | Run A | Run B |
|---|---:|---:|---:|
| q4 | 1.23× / 1.27× (managed) | 0.93× / 1.12× (foreign) | 0.89× / 0.97× (foreign) |
| q6 | 1.02× / 1.18× (foreign) | 1.27× / 1.16× (managed) | 1.05× / 1.06× (managed) |
| q15 | 1.15× / 1.20× (managed) | 1.03× / 1.12× (foreign) | 1.09× / 1.11× (foreign) |
| q26 | 1.65× / 1.17× (managed) | 0.95× / 1.18× (foreign) | 1.10× / 1.09× (managed) |
| q27 | 1.12× / 1.16× (foreign) | 1.18× / 1.14× (managed) | 1.05× / 1.09× (foreign) |
| q30 | 1.26× / 1.11× (managed) | 1.06× / 1.15× (foreign) | 1.11× / 1.10× (managed) |
| q60 | 1.34× / 1.27× (managed) | 0.98× / 1.10× (foreign) | 1.14× / 1.17× (foreign) |
| q62 | 1.27× / 1.17× (managed) | 1.14× / 1.22× (foreign) | 1.06× / 1.04× (managed) |
| q68 | 1.35× / 1.10× (managed) | 0.93× / 1.18× (foreign) | 1.11× / 1.10× (foreign) |
| q79 | 1.16× / 0.97× (managed) | 0.89× / 0.96× (foreign) | 1.07× / 1.01× (managed) |

More than 15% behind (ratios rounded to two decimals) by the samples after the warm-up: q4 (1.27×), q6 (1.18×), q15 (1.20×), q26 (1.17×), q27 (1.16×), q60 (1.27×), q62 (1.17×) in the first
run; q6 (1.16×), q26 (1.18×), q62 (1.22×), q68 (1.18×) in run A; q60 (1.17×) in run B. By medians: q4 (1.23×), q26 (1.65×), q30 (1.26×), q60 (1.34×), q62 (1.27×), q68 (1.35×), q79 (1.16×) in the first run; q6 (1.27×), q27 (1.18×) in run A;
none in run B.

Run B's median seconds with the range of its three samples, and the workers
launched, foreign / managed:

| Query | Foreign, s | Managed, s | Workers |
|---|---:|---:|---:|
| q4 | 75.8 (69.5–95.3) | 67.4 (67.2–73.0) | 5 / 5 |
| q6 | 3.4 (3.3–3.4) | 3.6 (3.5–4.6) | 3 / 3 |
| q15 | 32.4 (31.4–35.3) | 35.5 (35.4–35.6) | 13 / 13 |
| q26 | 5.0 (4.9–5.0) | 5.5 (5.3–10.2) | 3 / 3 |
| q27 | 5.0 (4.7–5.0) | 5.2 (5.0–5.4) | 3 / 3 |
| q30 | 6.4 (6.3–6.5) | 7.1 (7.0–8.6) | 3 / 3 |
| q60 | 6.9 (6.6–10.1) | 7.9 (7.5–7.9) | 6 / 6 |
| q62 | 12.5 (12.1–12.8) | 13.2 (13.2–15.2) | 5 / 5 |
| q68 | 18.5 (16.9–24.5) | 20.5 (17.6–21.4) | 5 / 5 |
| q79 | 28.7 (27.1–28.8) | 30.7 (27.3–37.2) | 5 / 5 |

The two faces plan and launch the same number of workers on every query of run B; in run A they launched a different number on q60 (7 / 6).
q4's ratios below 1 in run B come mostly from foreign samples that kept getting
faster (95.3, 75.8, 69.5 s), so it is no managed win. q26 returns no rows, so its
equal digests show little.

## Method

- **Choice of queries.** The eight queries that ran the managed face first and
  whose ratio there was 1.15× or more, rounded to two decimals, with q6 and q27, which were behind by
  their second samples. They are the earlier receipt's weak spots, not a sample
  of the 30: a second look at queries picked for a high ratio tends to find a
  lower one, order aside. q10, 1.19× with the foreign face first, was not
  repeated. The result says nothing about it or the other 19.
- **Builds.** Run A: `4aafd1081638`, the earlier receipt's. Run B:
  `9d2def8dfb93`, extension 0.10. Release builds. The two runs were on
  different days, so compare ratios, not seconds, and do not read a
  difference as the effect of the commits between them.
- **Samples.** `tpcds_sweep.py`, one process per query: per face one EXPLAIN, a
  first timed execution, one unrecorded warm-up, further timed samples, then one
  EXPLAIN ANALYZE. Two timed samples per face in the earlier receipt and in run A,
  three in run B. The cache state is not controlled.
- **Order.** Run A starts each query with the face that came second in the
  earlier receipt. Run B alternates by query, so each face goes first on five.
  The face that goes first loads the shared caches for the other.
- **Tables, server and host** are the earlier receipt's: foreign tables and
  managed twins in one database, not analyzed, a private server with a 12 GB
  memory cap on the host that also serves the catalog and the object store, over
  loopback.
- **Disturbance.** Both runs waited for a quiet host. During run A the rest of the host, the
  object store included, used 3.0 CPUs on average and 4.1 at most; during run B
  1.1 and 2.6. The one-minute load was 0.36 just before run B's timed pass
  and 4.48 at the end of the profile. The timer of a periodic indexing job of the
  host was inactive when checked before, during and after run B's timed pass.
- **Accuracy pass.** Before run B each query ran once per face beside other
  work, for the digests alone.

## CPU profile

`perf record` at 997 Hz on user-mode cycles, over the leader and its workers,
for one execution after an unrecorded one. Foreign first. Billions of cycles:

| Query | Foreign | Managed | Ratio | `ExecInterpExpr`, foreign | `ExecInterpExpr`, managed |
|---|---:|---:|---:|---:|---:|
| q6 | 11.8 | 14.2 | 1.20× | 0.1 | 2.0 |
| q26 | 22.2 | 25.1 | 1.13× | 1.4 | 2.4 |
| q62 | 28.4 | 33.4 | 1.18× | below 0.15 | 3.2 |

These are single executions, so the ratios are indications. They are larger than
run B's ratios of time for these queries (1.04× to 1.10×): the profile leaves out kernel time and
waiting, for the object store and between processes. PostgreSQL's
expression interpreter accounts for the largest part of the difference on q6 and
q62, and for about a third of it on q26.

The plans suggest why. In q6 neither face filters `store_sales`. The foreign
scan returns all 23 columns of the row slot, unread ones as NULL, because
core's planner lets a scan skip its projection that way
(`use_physical_tlist`). It never does so for a `CustomPath`, the managed face's
scan. So that scan fills the same wide slot and core then projects each row
into a slot of the three columns the plan needs. That this projection
causes the remaining lag is an inference. No build without it has been measured.
*(Later on 2026-12-26: [one has](managed-narrow-rows-before-after.md). On eight of
these queries the managed face took 4.5% less time on a build whose scans of
distinct columns without a condition are not projected, the first version of that
change. The foreign face took 0.8% more.)*

## Cost

RULES §10.1. Each run is priced as one start of the model's reference instance
(`r8id.4xlarge`, us-east-1). Run A counts from 2026-12-25 02:41:28 to 04:45:29
UTC, including 95 minutes of waiting for a quiet host. Run B counts from
2026-12-26 01:56:48 to 04:08:00 UTC, including its build, the accuracy pass,
the wait for its slot and the profile.

| Run | Billed interval | Logical GETs | Compute, Spot | Compute, On-Demand | Estimated S3 requests | Root volume | Subtotal, Spot | Subtotal, On-Demand |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| A | 7,441 s | 15,048 | 0.9591 USD | 2.7502 USD | 0.0060 USD | 0.0073 USD | 0.9724 USD | 2.7636 USD |
| B | 7,872 s | 24,110 | 1.0146 USD | 2.9095 USD | 0.0096 USD | 0.0078 USD | 1.0320 USD | 2.9269 USD |

Prices and route are [the model's](../../../../scripts/perf/aws-cost.md): one GET
per logical read at 0.0004 USD per thousand, same-region S3 Standard through a
gateway endpoint, no transfer charge.

**Missing inputs.** Wire GET, HEAD and LIST attempts were not counted, nor the
reads of the profile. The stored volume is unknown, so storage is not priced.
Catalog, encryption, logs, control plane, extra IOPS, cross-AZ traffic and taxes
are outside the model. The instance is a reference with half this host's CPUs,
not a declared allocation. One charge covers both faces, so no cost claim is made
for either.

All samples are in [the JSON record](managed-foreign-order-and-profile.json), which defines its numeric fields.
