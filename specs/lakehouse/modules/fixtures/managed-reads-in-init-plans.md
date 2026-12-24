# Workers for managed reads in init plans · managed and foreign faces · 2026-12-23

[Spec 22, parity follow-up 8](../../22-managed-vs-fdw-shapes.md#follow-up-slices-2026-12-04)
lets a statement keep its workers when an init plan reads a managed table.
This receipt compares both faces on 30 TPC-DS queries at SF10, on a release
build without the change (before) and on one with it (after).

Over the 30 queries the managed face went from 2.02× the foreign face's
time to 1.09× (geometric means of the per-query ratios). Within one
build, the sum of its medians was 2.19× the foreign face's before and
1.10× after: 1,733 s against 793 s, then 814 s against
739 s. Every result digest is equal on both faces and both builds.

## Method

- **Builds.** Before is `lakehouse-dev` `d31ec976eb33`. After is that commit
  plus the change of #584 as commit `671581ae3365`, before its last review
  fix. That fix hands the workers the command at which their leader read the
  table's attachment; it changes no scan's work. The change merged as
  `0ac0cbca22b7`, which also carries five commits the measured source
  lacks: #594 (the foreign planner and the core reader), #595 (the publisher
  and the extension version) and #596, #597 and #598 (tests, CI and one
  line of the roadmap).
- **Tables.** One database holds the foreign tables and managed twins with
  identical column types, neither analyzed. The arms differ only in
  `search_path`.
- **Runs.** One pass of `tpcds_sweep.py` per build. Per query and face the
  driver runs one EXPLAIN, a first timed execution and, when that ended under
  120 s, one unrecorded warm-up and a second timed sample (RULES §10); then
  one EXPLAIN ANALYZE. The face that went first decides for both, so
  q4, q24 and q43 kept their single first execution on both faces
  before, with no warm-up. A two-sample median is the mean of a first and a
  warm execution. The first sample is the larger on 38 of
  54 such arms before and 39 of 60 after.
- **Servers.** One data directory and one disk cache directory served every
  pass, the two trial passes included. Each pass ran in a server process
  started for it, so each began with an empty in-memory cache. The cache
  state at a pass's start is not controlled.
- **Host.** A private server with a 12 GB memory cap, on the 32-CPU host that
  also serves the catalog and the object store. The network is loopback, so
  these times say nothing about a remote object store.
- **Disturbance.** Another job of the host used about 9 of the 32 CPUs from
  12:01:38 UTC to the end of the before pass, after q33. The after pass ran
  without it. Compare the two faces within one build, where their executions
  share the conditions, rather than one face across the builds.

## Times

Median seconds; with two samples, the mean of a first and a warm execution.
Workers are those launched in the captured EXPLAIN ANALYZE, summed over the
plan, foreign / managed.

| Query | Before: foreign | Before: managed | Ratio | Workers | After: foreign | After: managed | Ratio | Workers |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| q1 | 2.6 | 3.7 | 1.43× | 3 / 0 | 4.1 | 2.5 | 0.62× | 3 / 3 |
| q4 | 69.5 | 176.2 | 2.54× | 5 / 0 | 69.4 | 85.7 | 1.23× | 5 / 5 |
| q6 | 4.2 | 11.7 | 2.77× | 3 / 0 | 4.0 | 4.2 | 1.05× | 3 / 3 |
| q9 | 14.8 | 33.9 | 2.29× | 30 / 0 | 14.8 | 16.3 | 1.11× | 30 / 30 |
| q10 | 7.7 | 22.6 | 2.93× | 8 / 0 | 7.3 | 20.7 | 2.85× | 7 / 0 |
| q11 | 33.5 | 82.2 | 2.46× | 5 / 0 | 34.0 | 37.1 | 1.09× | 5 / 5 |
| q14 | 37.9 | 73.0 | 1.93× | 17 / 0 | 35.3 | 39.4 | 1.12× | 16 / 16 |
| q15 | 33.5 | 72.0 | 2.15× | 14 / 0 | 34.5 | 38.8 | 1.12× | 13 / 14 |
| q22 | 2.1 | 1.9 | 0.93× | 3 / 3 | 2.0 | 1.9 | 0.94× | 3 / 3 |
| q24 | 61.6 | 156.0 | 2.53× | 14 / 0 | 58.5 | 61.4 | 1.05× | 14 / 14 |
| q25 | 63.6 | 142.3 | 2.24× | 12 / 0 | 57.9 | 64.8 | 1.12× | 12 / 12 |
| q26 | 5.4 | 22.4 | 4.16× | 3 / 0 | 5.4 | 7.5 | 1.39× | 3 / 3 |
| q27 | 5.4 | 16.7 | 3.09× | 3 / 0 | 5.3 | 6.1 | 1.15× | 3 / 3 |
| q30 | 7.6 | 9.2 | 1.20× | 3 / 3 | 7.6 | 9.2 | 1.22× | 3 / 3 |
| q33 | 3.2 | 2.9 | 0.90× | 3 / 0 | 2.9 | 2.4 | 0.84× | 3 / 3 |
| q34 | 30.0 | 56.1 | 1.87× | 5 / 0 | 27.7 | 27.8 | 1.00× | 5 / 5 |
| q42 | 54.4 | 140.3 | 2.58× | 3 / 0 | 51.8 | 51.6 | 1.00× | 3 / 3 |
| q43 | 63.2 | 151.7 | 2.40× | 3 / 0 | 52.4 | 50.6 | 0.97× | 3 / 3 |
| q48 | 11.4 | 15.8 | 1.39× | 10 / 0 | 8.9 | 8.6 | 0.97× | 10 / 10 |
| q51 | 18.9 | 54.4 | 2.87× | 3 / 0 | 17.0 | 18.1 | 1.07× | 3 / 3 |
| q58 | 31.4 | 36.7 | 1.17× | 5 / 0 | 26.3 | 26.7 | 1.01× | 5 / 4 |
| q60 | 9.1 | 11.4 | 1.25× | 7 / 7 | 7.9 | 10.7 | 1.36× | 6 / 7 |
| q61 | 9.4 | 30.9 | 3.29× | 3 / 0 | 8.5 | 7.8 | 0.91× | 3 / 3 |
| q62 | 14.7 | 28.4 | 1.93× | 5 / 0 | 13.3 | 16.7 | 1.26× | 5 / 5 |
| q63 | 22.9 | 63.8 | 2.79× | 3 / 0 | 21.0 | 21.4 | 1.02× | 3 / 3 |
| q68 | 20.9 | 65.2 | 3.12× | 6 / 0 | 20.3 | 24.7 | 1.22× | 5 / 5 |
| q78 | 22.7 | 62.4 | 2.75× | 5 / 0 | 21.7 | 23.6 | 1.09× | 5 / 5 |
| q79 | 29.6 | 83.1 | 2.81× | 5 / 0 | 31.3 | 37.1 | 1.18× | 5 / 5 |
| q85 | 3.8 | 3.5 | 0.91× | 3 / 0 | 3.2 | 3.0 | 0.91× | 3 / 3 |
| q99 | 97.8 | 103.0 | 1.05× | 3 / 0 | 85.3 | 87.8 | 1.03× | 3 / 3 |

22 of the 30 queries end within 15% of the foreign face's time (ratios rounded to two decimals).
q25, q26 and q58 return no rows, so their equal digests show little.
26 of the 30 queries launch the same number of workers on both faces after the
change; q15, q58 and q60 differ by one, and q10 launches none on the
managed face. Three queries already launched workers on the managed face before
the change (q22, q30 and q60); their ratios did not improve.
All samples are in [the JSON record](managed-reads-in-init-plans.json), which
defines its numeric fields and holds the timeline.

## What remains

- **q10 still runs without workers.** Its two `EXISTS` conditions joined by
  `OR` are sub plans, and it reads `customer_demographics` with the access
  method's sequential scan. The measured rule keeps both out of a parallel run;
  [follow-up 9](../../22-managed-vs-fdw-shapes.md#follow-up-slices-2026-12-04)
  changed it after this measurement, and
  [its receipt](managed-plain-scans-and-sub-plans.md) has the new times.
- **Slower with workers.** q4 (1.23×), q26 (1.39×), q30 (1.22×), q60 (1.36×), q62 (1.26×), q68 (1.22×) and q79 (1.18×)
  stay more than 15% behind. The causes are not established. With one or two
  samples a face, single ratios are rough. They also carry the effect of which
  face ran first, which [the next receipt](managed-plain-scans-and-sub-plans.md)
  measures under *Order*.
- **q99 is slow on both faces.** The grouped-membership rewrite of
  [spec 19](../../19-query-shape-taxonomy-and-cost-model.md) needs foreign
  tables pinned to a snapshot, and these are not pinned.

## Cost

RULES §10.1. The comparison is priced as one start of the model's reference
instance (`r8id.4xlarge`, us-east-1) from the creation of the run directory at
10:31:25 UTC to the last server stop at 15:39:43 UTC. Inside are the builds,
two trial passes of two queries each, the compared pass of each build, one
start on an interim commit that waited for a quiet host and was stopped
without a sweep, and the idle time between them. The run directory was
removed two hours later; those seconds are not charged.

| Billed interval | Compute, Spot | Compute, On-Demand | Estimated S3 requests | Root volume | Subtotal, Spot | Subtotal, On-Demand |
|---:|---:|---:|---:|---:|---:|---:|
| 18,498 s | 2.3842 USD | 6.8369 USD | 0.0319 USD | 0.0183 USD | 2.4344 USD | 6.8870 USD |

The requests are one GET per logical read, 79,736 in all
(75,146 in the compared passes and 4,590 in the trial passes), at 0.0004 USD
per thousand. The route is the model's: same-region S3 Standard through a
gateway endpoint, without a transfer charge.

**Missing inputs.** Wire GET, HEAD and LIST attempts were not counted, so
retries and metadata requests are not priced. The stored volume is unknown,
so storage is not priced. The builds' logs were not kept, so the interval
starts at the command that created the run directory. Catalog, encryption,
logs, control plane, extra IOPS, cross-AZ traffic and taxes are outside the
model. The instance is a reference with half this host's CPUs, not a declared
allocation. One charge covers the whole comparison, so no cost claim is made
for the change.
