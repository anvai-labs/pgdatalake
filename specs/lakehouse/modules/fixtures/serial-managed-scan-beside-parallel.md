# A serial managed scan beside a parallel one · managed and foreign faces · 2026-12-20

[Spec 22, parity follow-up 6](../../22-managed-vs-fdw-shapes.md#follow-up-slices-2026-12-04).
The same SF10 rig twice: a release build of `lakehouse-dev` `0fca8c60d4a`
(before), which holds the squash of shared read planning (#423), and a
release build of this change's code on it (after; its commit was
`9420892f7af` before the branch was later rebased). The two commits differ
by this change alone. The code was corrected after the measurement, as its
first two reviews named: the walks of the `ExecutorRun` hook continue under
a managed node; the early open's assertion covers only what all its callers
keep; and a managed read in an init plan or a sub plan kept the statement
out of parallel mode, until follow-ups 8 and 9. The recorded q30 shape has no such plan. The
recorded managed q68 shape has a `CTE cross_sales` init plan with managed
scans; the corrected hook kept that shape serial, until
[follow-up 8](../../22-managed-vs-fdw-shapes.md#follow-up-slices-2026-12-04). **The q68 worker and
timing results below are historical, not gains established for the
corrected code. Neither query was remeasured after the corrections.**
[Shared read planning](read-planning-faces.md) had made the faces' plans
equal; the receipt records what the earlier measured build changed.

## Method

As in [the read-planning receipt](read-planning-faces.md): one database holds
both faces, two arms differ only in `search_path`, and one pair pass of
`tpcds_sweep.py` runs q30 and q68 with one warm-up and at most three timed
samples per arm (RULES §10), with EXPLAIN ANALYZE captured per query and
arm. The runner measures one arm's whole sequence and then the other's,
query by query, and alternates which arm goes first: q30 ran the foreign
arm first and q68 the managed arm first, in both passes. A quiet gate
preceded each pass (load below 3 and no compiler, for six 20-second checks
in a row). The load average recorded at the end of each arm's run was
2.0–2.3 in the first pass. In the second pass other sessions' jobs ran on
the host: on q30 2.95 with the foreign arm and 4.30 with the managed arm,
and on q68 4.66 with the managed arm and 3.90 with the foreign arm. The
foreign arm is the control between the two passes.

## Workers launched

From the captured EXPLAIN ANALYZE, one number per Gather in plan order:

| Query | Before: foreign | Before: managed | After: foreign | After: managed |
|---|---|---|---|---|
| q30 | 3 | 0 | 3 | 3 |
| q68 | 2, 3 | 0, 0 | 2, 3 | 2, 3 |

Before, every parallel-aware managed scan ran in the leader alone, one loop
per scan: `store_sales` took 6,316 ms on q30 and 7,401 ms on q68. After, it
runs one loop per process, as the foreign scan does: four on q30 and three
on q68. Each plan also holds a serial scan beside its parallel part, on both
faces: `store` on q30 and `promotion` on q68.

## Timings

Median seconds over three samples, with result digests equal on both queries
in both passes:

| Query | Before: foreign | Before: managed | Ratio | After: foreign | After: managed | Ratio |
|---|---:|---:|---:|---:|---:|---:|
| q30 | 2.362 | 8.143 | 3.45× | 2.660 | 3.061 | 1.15× |
| q68 | 6.099 | 15.828 | 2.60× | 6.125 | 7.013 | 1.14× |

The samples, in their order, and each median's range. q30: foreign 2.585,
2.346, 2.362 (2.346–2.585) and managed 8.143, 8.192, 8.111 (8.111–8.192)
before; foreign 2.571, 2.717, 2.660 (2.571–2.717) and managed 3.043, 3.856,
3.061 (3.043–3.856) after. q68: foreign 6.050, 6.099, 6.110 (6.050–6.110) and
managed 17.407, 15.828, 15.707 (15.707–17.407) before; foreign 6.097, 6.163,
6.125 (6.097–6.163) and managed 7.492, 7.013, 6.931 (6.931–7.492) after.

The foreign arm is the control. On q30 its median was 2.362 s in the first
pass and 2.660 s in the second, where it ran first, before the load rose. On
q68 it did not move, 6.099 s and 6.125 s.

Planning made 5 load-table requests to the catalog on q30 and 13 on q68
(`plan_catalog_load_table_gets`), and 15 and 31 GETs to the object store in
all (`plan_object_gets`), the same on both faces in both passes. The historical
execution counters show no additional catalog load with early open. The
planning totals do not isolate any object requests made at open.

## What remains

- **q30 at 1.15× and q68 at 1.14×, read with the load in mind.** The two arms
  of a query did not run under the same load: in the second pass each
  managed arm ran with the higher load average, 4.30 against 2.95 on q30 as
  the load rose during the query, and 4.66 against 3.90 on q68 as it fell.
  Part of each ratio may be the host's. In the captured EXPLAIN ANALYZE of
  the second pass, `store_sales` takes 1,576 ms per process on the managed
  face against 1,326 ms on the foreign face, four processes each; on q68 it
  takes 2,474 against 1,941 ms, three processes each. The parallel managed
  scan appears to take longer per process than the parallel foreign scan of
  the same table. The cause is not established, and these numbers do not
  measure it. It is a separate slice.

## Cost

RULES §10.1. The two passes ran on the same host inside one continuous run,
so they are billed as one Linux EC2 start at the model's frozen public rates
for us-east-1 (the reference instance `r8id.4xlarge`, 16 vCPU and 128 GiB:
Spot 0.464 and On-Demand 1.33056 USD an hour), over the whole running
interval, idle included:

| From (UTC) | To | Seconds | What ran |
|---|---|---:|---|
| 00:15:32 | 00:16:52 | 80 | rig switched to the first build |
| 00:16:53 | 00:20:13 | 200 | first pass's quiet-gate wait |
| 00:20:13 | 00:23:00 | 167 | first pass's sweep |
| 00:23:00 | 00:23:58 | 58 | rig switched to the second build |
| 00:23:58 | 00:27:39 | 221 | second pass's quiet-gate wait |
| 00:27:39 | 00:29:17 | 98 | second pass's sweep |
| 00:29:17 | 00:30:15 | 58 | rig restored to the branch tip |
| **00:15:32** | **00:30:15** | **883** | **one launch, charged** |

The sweeps themselves ran for 265 s (167 s plus 98 s). The interval from
00:16:53 to 00:29:17 spans both sweeps, both quiet-gate waits and the switch
between builds (744 s). The model charges 883 s, from the first switch to
the end of the restore, including idle time.

| Billed interval | Compute, Spot | Compute, On-Demand | Estimated S3 requests | Root volume | Subtotal, Spot | Subtotal, On-Demand |
|---:|---:|---:|---:|---:|---:|---:|
| 883 s | 0.113809 USD | 0.326357 USD | 0.002412 USD | 0.000872 USD | 0.1171 USD | 0.3296 USD |

The S3 requests are an estimate: one GET per logical read, 3,015 in each
pass (6,030 together), at 0.0004 USD per thousand. The route is the model's,
private to same-region S3 Standard through a gateway endpoint, with no
transfer charge.

**Missing inputs, and the claims withheld for them.** The runner recorded no
wire attempts (its `GET`, `HEAD` and `LIST` counts are missing), so retries
and metadata requests beyond the logical reads are not priced. The stored
volume is unknown, so S3 storage is not priced. The catalog, logs, extra
IOPS and taxes are outside the model. The instance is the model's reference
and not a declared allocation (`shape=reference_only`): the comparison ran on
a workstation under WSL, whose timings at these prices are a model. One
launch is charged for both builds, so the figure prices the comparison as a
whole and not either build alone; the two arms' intervals also differ in
length, so no cost claim is made from it for the change.
