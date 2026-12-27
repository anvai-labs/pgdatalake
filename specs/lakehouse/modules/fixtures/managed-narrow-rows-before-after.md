# Managed scans before and after the narrow row · 2026-12-26

[Follow-up 12 of spec 22](../../22-managed-vs-fdw-shapes.md) lets a managed
table's scan fill the row its plan asks for, so that core no longer projects each
row. It applies to a scan of distinct columns without a condition: the large fact-table scans
of these queries, not the filtered scans of their small tables. This receipt times eight TPC-DS queries at SF10 on a build without the change
and one with it, on both faces. The foreign face is the control: its scan does not
get the narrow row. It does share the loop that fills a row, which the change edited.

By the samples after the warm-up, the managed face took 4.5% less time with
the change (geometric mean of eight queries), while the control took 0.8% more. That movement
can be noise or a small cost of the edited loop. In the profile below the control's total cycles are
flat, so such a cost is small if there is one. The managed face was
1.08× the foreign one before and 1.02× after
(1.03× against the control's times before). The gain is small, about the size
of the spread of some queries, and each figure rests on two or three samples: read it as
an indication over eight queries, not as a figure for one of them. Every digest is
equal on both faces and both builds.

**The build measured is the change's first version** (`d97fdcf26a67`). Before it
merged as `71a13a1a102e`, it got a repair for cursors, which adds a few assignments per
row to the same path, and a clear of the row at the end of a plain scan, once per scan. The merged
commit also sits on later changes that the measured build does not have. One of them, #655, changes
which Bloom filters both faces read and trust. *(Later: the merged code
[was measured on 2026-12-27](managed-narrow-rows-merged.md): the managed face took 4.7% less time
and the control 3.4% more.)*

## Times

| Figure (geometric mean of the ratios per query) | Managed, after against before | Foreign (control) | Managed / foreign, before | after |
|---|---:|---:|---:|---:|
| Samples after the warm-up | −4.5% | +0.8% | 1.08× | 1.02× |
| The same without q68 and q79 | −4.6% | +0.2% | 1.08× | 1.03× |
| Medians of three | −5.8% | +1.3% | 1.08× | 1.00× |

Median seconds with the range of the three samples. The change is that of the mean of the two
samples after the warm-up:

| Query | Managed, before | Managed, after | Change | Foreign, before | Foreign, after | Change |
|---|---:|---:|---:|---:|---:|---:|
| q6 | 3.65 (3.48–3.65) | 3.45 (3.42–3.46) | −3.7% | 3.37 (3.29–4.28) | 3.47 (3.35–4.21) | +2.3% |
| q26 | 5.28 (5.11–7.86) | 5.04 (4.96–7.32) | −3.7% | 4.75 (4.71–4.85) | 4.85 (4.80–4.95) | +2.4% |
| q27 | 5.44 (5.36–7.95) | 4.90 (4.87–7.67) | −9.5% | 4.88 (4.82–4.96) | 4.82 (4.75–4.90) | −2.1% |
| q30 | 6.93 (6.85–7.12) | 6.62 (6.59–6.64) | −3.9% | 6.58 (6.39–9.26) | 6.58 (6.31–8.79) | −0.6% |
| q60 | 7.42 (7.42–7.62) | 7.24 (7.12–7.28) | −4.2% | 7.10 (6.71–10.29) | 6.96 (6.53–9.96) | −2.3% |
| q62 | 13.06 (12.66–18.49) | 12.61 (12.56–17.65) | −2.1% | 12.30 (11.71–12.62) | 12.16 (11.92–12.20) | +1.4% |
| q68 | 19.01 (16.95–27.17) | 18.91 (16.81–24.94) | −0.7% | 18.66 (16.79–19.06) | 18.01 (15.98–20.25) | −5.2% |
| q79 | 35.45 (30.15–35.70) | 30.05 (28.06–30.70) | −7.7% | 30.93 (25.79–40.11) | 35.19 (28.13–37.90) | +11.6% |

q68 and q79 are the noisy ones: on the same build the foreign samples of q79 differ
by more than the change does, and q79's control moved by +11.6%. The first sample of the
face that goes first is usually the slowest, as it loads caches; that is why the table's
changes leave the first samples out. q26 returns no rows, so its equal digests show little.
Both faces launched the same number of workers on each query, on both builds.

## CPU profile

`perf record` at 997 Hz on user-mode cycles, over the leader and its workers, for one
execution after an unrecorded one. Billions of cycles, before / after. The figures before
are those of [the earlier profile](managed-foreign-order-and-profile.md) of the same
build, taken about two hours earlier:

| Query | Foreign | Managed | Managed / foreign | `ExecInterpExpr`, managed |
|---|---:|---:|---:|---:|
| q6 | 11.8 / 11.9 | 14.2 / 12.8 | 1.20× / 1.08× | 2.0 / 1.0 |
| q62 | 28.4 / 28.2 | 33.4 / 30.1 | 1.18× / 1.07× | 3.2 / 1.5 |

These are single executions. The managed face spends fewer cycles, and more than half of the
difference is in core's expression interpreter, as that profile suggested. What is
left of the interpreter on the managed face was not looked into.

The control's total cycles are flat, but its row loop, `lakehouse_row_builder_fill`, went from 1.48 to
1.51 billion on q6 and from 2.93 to 3.24 billion on q62.

## Method

- **Choice of queries.** Eight of the ten queries of the earlier receipt. q4 and q15 were
  left out to fit the time slot. Those ten were picked because the managed face lagged on
  them, so this is no sample of the 99.
- **Builds.** Before: `9d2def8dfb93`. After: `d97fdcf26a67`, whose
  parent has the same sources as the build before. Release builds, extension 0.10.
- **Samples and order.** `tpcds_sweep.py`, one process per query and build: per face one
  EXPLAIN, a first timed execution, one unrecorded warm-up, two further timed samples, then
  one EXPLAIN ANALYZE. Both builds were timed with the runner of `9d2def8dfb93`. For each query both builds ran one after the other, with the same face
  first and a restarted server for each. The build and the face that go first alternate, so each
  combination came first twice. The cache state is not controlled.
- **Tables, server and host** are the earlier receipt's.
- **Disturbance.** The rest of the host, the object store included, used 1.1 CPUs on average
  and 2.9 at most. Another client was reading from the object store at the start. The host's
  network connection was lost to other machines during the run, at a time not known exactly; the server,
  the catalog and the store are on the host and were reached over loopback. The host restarted several
  times later that day, all after the run had ended.

## Cost

RULES §10.1. Priced as one start of the model's reference instance (`r8id.4xlarge`, us-east-1),
from 05:22:46 to 05:56:55 UTC, the profile included and the builds not.

| Billed interval | Logical GETs | Compute, Spot | Compute, On-Demand | Estimated S3 requests | Root volume | Subtotal, Spot | Subtotal, On-Demand |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 2,049 s | 20,471 | 0.2641 USD | 0.7573 USD | 0.0082 USD | 0.0020 USD | 0.2743 USD | 0.7675 USD |

Prices and route are [the model's](../../../../scripts/perf/aws-cost.md): one GET per logical
read at 0.0004 USD per thousand, same-region S3 Standard through a gateway endpoint, no
transfer charge.

**Missing inputs.** Wire GET, HEAD and LIST attempts were not counted, nor the reads of the
profile. The stored volume is unknown, so storage is not priced. Catalog, encryption, logs,
control plane, extra IOPS, cross-AZ traffic and taxes are outside the model. The instance is a
reference with half this host's CPUs, not a declared allocation. One charge covers both builds
and both faces, so no cost claim is made for either.

All samples are in [the JSON record](managed-narrow-rows-before-after.json), which defines its numeric fields.
