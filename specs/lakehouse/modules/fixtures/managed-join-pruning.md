# The managed face takes the runtime join filter · managed and foreign faces · 2026-12-21

[Spec 22, parity follow-up 7](../../22-managed-vs-fdw-shapes.md#follow-up-slices-2026-12-04).
The same SF10 rig twice: a release build of `lakehouse-dev` `2a96565800d2`
(before), which holds the squashes of shared read planning (#423), of the
serial managed scan beside a parallel one (#447) and of the one join filter
with a plug per face (#451), and a release build of this change's code on it
(after; commit `bcace6664279`, the branch's first commit). The two commits
differ by the first implementation alone. These measurements predate the
review fixes for managed conversion errors and owner-rights views.

[Shared read planning](read-planning-faces.md) had made the faces' plans
equal and recorded q22 at 3.2–3.3×: the foreign scan of `inventory` skipped
132 of 145 files through a completed join bound, and the managed scan read
them all. This receipt records what the managed face's plug changes.

## Method

As in [the read-planning receipt](read-planning-faces.md): one database holds
both faces, two arms differ only in `search_path`, and one pair pass of
`tpcds_sweep.py` runs q22 with one warm-up and at most three timed samples
per arm (RULES §10), with EXPLAIN ANALYZE captured per query and arm. The
runner measures one arm's whole sequence and then the other's: the foreign
arm ran first, in both passes. A quiet gate preceded each pass (load below 3
and no compiler, for six 20-second checks in a row; the load was 0.91 when the first pass was let through and 1.97 at the second). The load average recorded at the end of each arm's run was 0.84 with the foreign arm and 1.32 with the managed arm before, and 1.81 and 2.06 after. The foreign arm is the control between the two passes.

## The join filter on `inventory`

From the captured EXPLAIN ANALYZE. The plan shape is the same on both faces
in both passes: three parallel hash joins under a `Gather Merge` that
launched 3 workers; each scan below ran four loops, the leader's and the
workers'.

| Pass and face | Join keys observed | Completed join bound | Files skipped by the join | Rows of `inventory` per process | `inventory` scan, ms per process |
|---|---:|---|---:|---:|---:|
| before, foreign | 6535 | yes | 132 | 3,032,636 | 185 |
| before, managed | none (no filter) | not reported: no filter | none (no filter) | 33,277,500 | 1977 |
| after, foreign | 6535 | yes | 132 | 3,032,636 | 186 |
| after, managed | 6535 | yes | 132 | 3,032,636 | 205 |

Before, the managed scan of `inventory` read all 145 files, about 33.3 million rows per process against the foreign scan's 3.0 million, and printed no join line: it had no filter. After, it prints the foreign scan's lines: 6,535 join keys observed, a completed bound, 132 files skipped of 145 examined. The foreign arm printed the same lines in both passes.

## Timings

Median seconds over three samples, with one result digest on both faces in both passes (fb9566c6910f9d1a):

| Query | Before: foreign | Before: managed | Ratio | After: foreign | After: managed | Ratio |
|---|---:|---:|---:|---:|---:|---:|
| q22 | 0.838 | 2.786 | 3.32× | 0.801 | 0.861 | 1.07× |

The samples, in their order, and each median's range. Before: foreign
1.293, 0.769, 0.838 (0.769–1.293) and managed 3.007, 2.743, 2.786 (2.743–3.007).
After: foreign 0.852, 0.770, 0.801 (0.770–0.852) and managed 0.891, 0.845, 0.861 (0.845–0.891).
The managed face's median fell 3.2×, from 2.786 s to 0.861 s.

The foreign arm is the control. Its median was 0.838 s in the first pass and 0.801 s in the second. Its first sample of the first pass, 1.293 s, is above its other two: that arm ran first, after the rig had been switched to a new build.

The driver's logical reads from the object store fell with the files: 812 GETs on the managed arm before, 152 after, the foreign arm's 152 in both passes. Planning made 4 load-table requests to the catalog and 12 GETs to the object store, and the execution-time counters show 4 load-table requests and 0 configuration requests, the same on both faces in both passes. Those counters do not read the extension's own tables, so they do not isolate the one catalog-local read the plug makes at executor start for a managed scan in such a join.

## What remains

- **q22 at 1.07×, read with the load and the plan in mind.** In the
  second pass the managed arm ran with the higher load average, 2.06 against 1.81. Its three samples (0.845–0.891 s) all lie above the foreign arm's median, and the two ranges overlap by 7 ms. Part of the ratio may be the host's. In the captured EXPLAIN ANALYZE of that pass the `inventory` scan takes 205 ms per process on the managed face against 186 ms on the foreign face, four processes each and the same rows; the `item` build takes 60 against 27 ms (its scan 15 against 7 ms), and the sort above the joins 551 against 467 ms. The `item` build's gap is in the first pass too (59 against 27 ms), so this change did not add it. The causes are not established, and these numbers do not measure them.
- **Range only.** The measured build used managed ranges. The
  implementation reviewed then proved that the open probe's projected columns
  convert losslessly before installing a range; that proof was removed on
  2026-12-22. The historical three-hundred-file control read files
  inside the range that held no key. Since 2026-12-30 both eligible
  probes skip 297 files in that control with a proved sparse set.
  The timing above covers only the earlier implementation.
- **Other scan paths.** A full-width serial read with neither an eligible
  pushed predicate nor, since 2026-12-25, a condition with a value fixed at the
  start uses the access method's sequential scan. Either can
  enable a full-width `CustomScan` that participates in the filter.
  A parallel-aware join
  without DSM keeps ordinary coverage on both faces, including the fixture's
  managed InitPlan. With DSM and zero workers launched, the leader can
  complete the shared build and prune. Since follow-up 8 (2026-12-23) that
  init plan keeps its workers, and the fixture pins the pruned probe. Reads through an owner-rights view,
  rows this transaction staged or deleted, truncate intents, capture-bound
  cuts and staged-mode reads are outside managed filter admission.

## Cost

RULES §10.1. The two passes ran on the same host inside one continuous run,
so they are billed as one Linux EC2 start at the model's frozen public rates
for us-east-1 (the reference instance `r8id.4xlarge`, 16 vCPU and 128 GiB:
Spot 0.464 and On-Demand 1.33056 USD an hour), over the whole running
interval, idle included:

| From (UTC) | To | Seconds | What ran |
|---|---|---:|---|
| 14:48:31 | 14:49:44 | 73 | rig switched to the first build |
| 14:49:44 | 14:51:25 | 101 | first pass's quiet-gate wait |
| 14:51:25 | 14:51:44 | 19 | first pass's sweep |
| 14:51:44 | 14:52:40 | 56 | rig switched to the second build |
| 14:52:40 | 14:54:20 | 100 | second pass's quiet-gate wait |
| 14:54:20 | 14:54:30 | 10 | second pass's sweep |
| 14:54:30 | 14:55:23 | 53 | rig restored to the branch tip |
| **14:48:31** | **14:55:23** | **412** | **one launch, charged** |

The sweeps themselves ran for 29 s (19 s plus 10 s). The interval from 14:49:44 to 14:54:30 spans both sweeps, both quiet-gate waits and the switch between builds (286 s). The model charges 412 s, from the first switch to the end of the restore, including idle time.

| Billed interval | Compute, Spot | Compute, On-Demand | Estimated S3 requests | Root volume | Subtotal, Spot | Subtotal, On-Demand |
|---:|---:|---:|---:|---:|---:|---:|
| 412 s | 0.053102 USD | 0.152275 USD | 0.000507 USD | 0.000407 USD | 0.0540 USD | 0.1532 USD |

The S3 requests are an estimate: one GET per logical read, 1,268 in the two passes together (964 and 304), at 0.0004 USD per thousand. The root volume is the model's default 32 GiB gp3. The route is the model's, private to same-region S3 Standard through a gateway endpoint, with no transfer charge.

**Missing inputs, and the claims withheld for them.** The runner recorded no
wire attempts (its `GET`, `HEAD` and `LIST` counts are missing), so retries
and metadata requests beyond the logical reads are not priced. The stored
volume is unknown, so S3 storage is not priced. The catalog, logs, extra
IOPS and taxes are outside the model. The instance is the model's reference
and not a declared allocation (`shape_basis=reference_only`): the comparison
ran on a workstation under WSL, whose timings at these prices are a model.
One launch is charged for both builds, so the figure prices the comparison
as a whole and not either build alone; no cost claim is made from it for the
change.

## SF10 q22 after the review fixes

A local SF10 replay built `85d7fd354df3b3aebc4673a555ceff3c0adcd846`, which
includes the conversion, view and cursor fixes. One warm-up per face
preceded three measured pairs on the same build and SF10 data, with dynamic
statistics. Pair order was foreign then managed, managed then foreign,
and foreign then managed.
Every sample returned the same 100 rows, with result digest
`fb9566c6910f9d1a22ff70f6ac0c0a01d118391e370aecf1d365ba87ebf30684`.
Both faces recorded 28 logical range GETs per execution, including workers.

| Face | Samples, seconds | Median, seconds | Min–max, seconds |
|---|---|---:|---:|
| Foreign | 1.743, 0.848, 0.812 | 0.848 | 0.812–1.743 |
| Managed | 1.673, 0.921, 0.892 | 0.921 | 0.892–1.673 |

The recorded host load averages were 23.16–24.40. This replay covers q22
result and read-count parity under that load. The follow-up changing this
receipt and the fixture leaves the benchmark's production build inputs
identical to the measured commit. The earlier sections describe the original
paired before/after run.

RULES §10.1. The recorded replay pass ran for 17.747 s, including planning,
warm-ups and all six measured queries. The model prices that interval as one
start with the 60-second minimum at the frozen us-east-1 reference rates
above. The modeled subtotals for that interval are $0.00789 Spot and
$0.02233 On-Demand. They include an estimated $0.0000992 for 248 logical
GETs. Wire GET, HEAD and LIST attempt counts are unavailable.

The model uses a 32 GiB gp3 root volume, instance NVMe for cache and a
private route to same-region S3 Standard through a gateway endpoint.
Stored volume, unmetered requests, catalog, encryption, logs, control
plane, extra IOPS and throughput, cross-AZ traffic, client egress and taxes
are unpriced. Setup, teardown and idle time outside the recorded pass
are unavailable, so the receipt withholds full-run cost.
