# Workers beside plain scans and sub plans · managed and foreign faces · 2026-12-24

[Spec 22, parity follow-up 9](../../22-managed-vs-fdw-shapes.md#follow-up-slices-2026-12-04)
lets a statement keep its workers beside a plain scan of a managed table and
a managed read in a sub plan. TPC-DS q10 has both. This receipt compares the
two faces on 30 TPC-DS queries at SF10, on one release build that has the change.

q10 takes 7.6 s on the managed face and 6.3 s on the foreign one, 1.19×,
with 7 workers launched on each. In [the previous receipt](managed-reads-in-init-plans.md),
without the change, it took 20.7 s against 7.3 s, 2.85×, with none on the managed face.

Over the 30 queries the managed face takes 1.06× the foreign face's time
(geometric mean of the per-query ratios); the sums of the medians are
814 s and 764 s. Every result digest is equal on both faces, and equal to
the previous receipt's.

## Method

- **Build.** `lakehouse-dev` at `4aafd1081638`, which contains #602
  (`1f9199be58b3`). There is no arm without the change: the previous receipt
  measured an older commit, on another day. Compare ratios between the two
  receipts, not seconds, and do not read a ratio's change as the effect of
  #602 alone.
- **Tables.** One database holds the foreign tables and managed twins with
  identical column types, neither analyzed. The arms differ only in
  `search_path`.
- **Accuracy pass.** Each query ran once per face at low CPU priority beside
  other work. It checks results and workers; its times are not used.
- **Timed pass.** Per query and face `tpcds_sweep.py` runs one EXPLAIN, a first
  timed execution, one unrecorded warm-up, a second timed sample (RULES §10)
  and one EXPLAIN ANALYZE. The face that goes first alternates by query. A
  median is the mean of a first and a warm execution; the first is the larger
  on 46 of 60 arms.
- **Order.** The face that ran first likely loads the shared caches for the
  second. In the timed executions and the warm-up the first face read 6.70 GB
  from the disk cache and the object store, the second 2.55 GB. The second had
  no disk-cache hit on 27 of 30 queries; q4, q14 and q15 are the exceptions, and
  on q4 both faces read about 2.3 GB, so this does not explain its ratio. Each query has one fixed order, so its ratio of medians
  carries that bias, in either direction. The previous receipt used the same
  order, so its ratios carry it too. Geometric means of the ratios:

  | First face | Queries | Medians | First samples | Second samples |
  |---|---:|---:|---:|---:|
  | foreign | 15 | 0.96× | 0.89× | 1.05× |
  | managed | 15 | 1.16× | 1.25× | 1.07× |

  Over all 30 queries the two orders balance: 1.06× on the first samples and
  1.06× on the second. For one query, read the second samples.
- **Servers.** Both passes used one data directory and one disk cache
  directory, each in a server process started for it. The accuracy pass ran
  first, so the timed pass began with a used disk cache. The cache state is not
  controlled.
- **Host.** A private server with a 12 GB memory cap, on the 32-CPU host that
  also serves the catalog and the object store. The network is loopback, so
  these times say nothing about a remote object store.
- **Disturbance.** The timed pass waited until 85% of the CPUs were idle. During
  it the rest of the host, the object store included, used 1.5 CPUs on
  average and at most 2.9.

## Times

Median seconds of the timed pass. Workers are those launched in its captured
EXPLAIN ANALYZE, summed over the plan, foreign / managed. "First face" is the
face that ran first, and "Second samples" the ratio of the second samples
alone. The last column is the ratio of medians of the previous receipt's build
with follow-up 8 alone, also from two samples per query and face, in the same
order.

| Query | First face | Foreign | Managed | Ratio | Second samples | Workers | Previous ratio |
|---|---|---:|---:|---:|---:|---:|---:|
| q1 | foreign | 3.6 | 2.5 | 0.71× | 1.02× | 3 / 3 | 0.62× |
| q4 | managed | 84.8 | 104.1 | 1.23× | 1.27× | 5 / 5 | 1.23× |
| q6 | foreign | 4.2 | 4.2 | 1.02× | 1.18× | 3 / 3 | 1.05× |
| q9 | managed | 12.9 | 13.3 | 1.04× | 1.01× | 30 / 30 | 1.11× |
| q10 | foreign | 6.3 | 7.6 | 1.19× | 1.17× | 7 / 7 | 2.85× |
| q11 | managed | 32.1 | 33.8 | 1.05× | 1.00× | 5 / 5 | 1.09× |
| q14 | foreign | 36.1 | 38.4 | 1.06× | 1.09× | 16 / 17 | 1.12× |
| q15 | managed | 33.8 | 38.7 | 1.15× | 1.20× | 14 / 13 | 1.12× |
| q22 | foreign | 2.0 | 1.9 | 0.97× | 1.09× | 3 / 3 | 0.94× |
| q24 | managed | 57.0 | 60.8 | 1.07× | 1.02× | 14 / 14 | 1.05× |
| q25 | foreign | 60.9 | 62.6 | 1.03× | 1.02× | 12 / 12 | 1.12× |
| q26 | managed | 5.1 | 8.4 | 1.65× | 1.17× | 3 / 3 | 1.39× |
| q27 | foreign | 5.2 | 5.9 | 1.12× | 1.16× | 3 / 3 | 1.15× |
| q30 | managed | 6.8 | 8.6 | 1.26× | 1.11× | 3 / 3 | 1.22× |
| q33 | foreign | 2.5 | 2.3 | 0.89× | 1.07× | 3 / 3 | 0.84× |
| q34 | managed | 30.5 | 33.0 | 1.08× | 0.89× | 5 / 5 | 1.00× |
| q42 | foreign | 57.1 | 55.8 | 0.98× | 1.01× | 3 / 3 | 1.00× |
| q43 | managed | 53.2 | 54.3 | 1.02× | 1.12× | 3 / 3 | 0.97× |
| q48 | foreign | 7.4 | 6.7 | 0.90× | 1.03× | 10 / 10 | 0.97× |
| q51 | managed | 18.4 | 18.5 | 1.01× | 0.90× | 3 / 3 | 1.07× |
| q58 | foreign | 29.1 | 24.5 | 0.84× | 0.95× | 5 / 4 | 1.01× |
| q60 | managed | 7.7 | 10.4 | 1.34× | 1.27× | 7 / 7 | 1.36× |
| q61 | foreign | 7.8 | 7.5 | 0.96× | 1.09× | 3 / 3 | 0.91× |
| q62 | managed | 12.9 | 16.4 | 1.27× | 1.17× | 5 / 5 | 1.26× |
| q63 | foreign | 23.4 | 22.0 | 0.94× | 0.98× | 3 / 3 | 1.02× |
| q68 | managed | 19.4 | 26.2 | 1.35× | 1.10× | 5 / 5 | 1.22× |
| q78 | foreign | 21.0 | 20.6 | 0.98× | 0.94× | 5 / 5 | 1.09× |
| q79 | managed | 29.8 | 34.5 | 1.16× | 0.97× | 5 / 5 | 1.18× |
| q85 | foreign | 2.8 | 2.6 | 0.92× | 0.99× | 3 / 3 | 0.91× |
| q99 | managed | 90.1 | 87.9 | 0.97× | 0.93× | 3 / 3 | 1.03× |

20 of the 30 queries end within 15% of the foreign face's time (ratios rounded
to two decimals), 8 are slower and 2 faster. q25, q26 and q58 return no rows,
so their equal digests show little. Both faces plan the same number of workers
on 29 queries; q58 plans 6 on the foreign face and 4 on the managed one. q14 and q15
plan the same and launched one apart.
All samples are in [the JSON record](managed-plain-scans-and-sub-plans.json),
which defines its numeric fields and holds the timeline.

## What remains

- **Single slower queries are not established.** By their medians 8 queries
  are more than 15% behind: q4 (1.23×), q10 (1.19×), q26 (1.65×), q30 (1.26×), q60 (1.34×), q62 (1.27×), q68 (1.35×), q79 (1.16×).
  All but q10 ran the managed face first, and both faster queries, q1 and
  q58, ran the foreign one first. By the second samples 5 of the 8 stay
  behind: q4 (1.27×), q10 (1.17×), q26 (1.17×), q60 (1.27×), q62 (1.17×).
  Three others pass 15% by the second samples alone:
  q6 (1.18×), q15 (1.20×), q27 (1.16×).
  q10 aside, two queries are more than 15% behind by the second samples of
  both receipts: q6 (1.17×, then 1.18×) and q60 (1.30×, then 1.27×).
  A run with both orders per query would settle the rest.
  *(2026-12-26: [done for ten of them](managed-foreign-order-and-profile.md), q10 not among them. By the second samples, with the other order on the same build, q6 (1.16×), q26 (1.18×), q62 (1.22×) and q68 (1.18×) are more than 15% behind. On a later build only q60 is (1.17×), by the samples after the warm-up.)*
- **q99 is slow on both faces**, for the reason the previous receipt gives.

## Cost

RULES §10.1. The work is priced as one start of the model's reference instance
(`r8id.4xlarge`, us-east-1) from the creation of the run directory at 12:15:42
UTC to the last server stop at 15:34:18 UTC. Inside are the build, a first
timed pass that was stopped beside another job, the accuracy pass, the timed
pass and the waits between them. The stopped pass had completed q1 alone; its
times are not used.

| Billed interval | Compute, Spot | Compute, On-Demand | Estimated S3 requests | Root volume | Subtotal, Spot | Subtotal, On-Demand |
|---:|---:|---:|---:|---:|---:|---:|
| 11,916 s | 1.5358 USD | 4.4042 USD | 0.0248 USD | 0.0118 USD | 1.5724 USD | 4.4407 USD |

The requests are one GET per logical read, 61,944 in the accuracy and timed
passes, at 0.0004 USD per thousand. The route is the model's: same-region S3
Standard through a gateway endpoint, without a transfer charge.

**Missing inputs.** Wire GET, HEAD and LIST attempts were not counted, so
retries and metadata requests are not priced. The reads of the stopped pass
(302 logical GETs for q1, an unknown number for the query it was stopped in)
and of the setup are not priced. The stored volume is unknown, so storage is not
priced. Catalog, encryption, logs, control plane, extra IOPS, cross-AZ traffic
and taxes are outside the model. The instance is a reference with half this
host's CPUs, not a declared allocation. One charge covers all the work, so no
cost claim is made for the change.
