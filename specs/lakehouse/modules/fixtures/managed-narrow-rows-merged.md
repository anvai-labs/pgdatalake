# The narrow row as merged, before and after · 2026-12-27

[The receipt of 2026-12-26](managed-narrow-rows-before-after.md) timed the first version of
the change that lets a managed scan fill only the columns its plan asks for (#668). This one repeats
it with the merged commit `71a13a1a102e` and its parent
`243fd05b098c`: the same eight TPC-DS queries at SF10, on both faces. The foreign face
is again the control.

By the samples after the warm-up, the managed face took 4.7% less time with the change
(geometric mean of eight queries), against 4.5% in the earlier run. The managed face
was 1.09× the foreign one before and 1.00× after, but
**1.04× against the control's times before**.

**The control moved too.** It took 3.4% more time, which makes up about 41% of the step
from 1.09× to 1.00× (on a log scale). The run does not show
that the two faces are now equal. The control shares the loop that fills a row, which the change edited, so a
small cost there is possible; this run cannot tell that from noise or from an effect of the order. Read the
figures as an indication over eight queries that were picked because the managed face lagged on them,
not as a figure for one query or for the whole set.

## Times

| Figure (geometric mean of the ratios per query) | Managed, after against before | Foreign (control) | Managed / foreign, before | after |
|---|---:|---:|---:|---:|
| Samples after the warm-up | −4.7% | +3.4% | 1.09× | 1.00× |
| The same without q68 and q79 | −6.2% | +1.1% | 1.09× | 1.01× |
| Medians of three | −4.9% | +3.6% | 1.10× | 1.01× |
| 2026-12-26, first version, samples after the warm-up | −4.5% | +0.8% | 1.08× | 1.02× |

Median seconds with the range of the three samples. The change is that of the mean of the two
samples after the warm-up:

| Query | Managed, before | Managed, after | Change | Foreign, before | Foreign, after | Change |
|---|---:|---:|---:|---:|---:|---:|
| q6 | 3.76 (3.62–3.77) | 3.33 (3.18–3.69) | −11.8% | 3.36 (3.28–7.31) | 3.48 (3.42–4.10) | +4.0% |
| q26 | 5.52 (5.12–7.90) | 5.08 (5.01–8.17) | −5.1% | 4.83 (4.68–4.86) | 4.84 (4.78–4.85) | +1.5% |
| q27 | 5.39 (5.17–7.72) | 4.96 (4.89–7.41) | −6.8% | 4.77 (4.71–4.86) | 4.95 (4.85–5.03) | +3.4% |
| q30 | 7.13 (6.88–7.26) | 6.74 (6.63–6.74) | −5.4% | 6.48 (6.44–9.07) | 6.50 (6.34–9.21) | −0.7% |
| q60 | 7.68 (7.18–7.68) | 7.12 (7.05–7.19) | −7.7% | 7.38 (6.92–11.70) | 7.09 (6.91–10.11) | −2.1% |
| q62 | 13.12 (12.59–18.19) | 13.11 (12.59–20.08) | −0.1% | 12.29 (12.01–12.59) | 12.23 (12.05–12.71) | +0.6% |
| q68 | 22.66 (21.03–33.32) | 22.14 (19.63–31.07) | −4.4% | 21.24 (21.19–22.55) | 22.18 (21.25–23.16) | +3.5% |
| q79 | 35.46 (31.39–35.49) | 36.95 (35.46–37.09) | +4.3% | 30.11 (29.86–46.66) | 36.84 (34.13–44.82) | +18.4% |

The table sets q68 and q79 aside in one line because the earlier receipt found them noisy. That
does not explain q79 here: its control was slower with the change in both runs, by 11.6% and then by
18.4%, and in this run its samples after the warm-up do not overlap between the builds. **Both runs used the same order**, with
the same build and face first on each query, and on q79 that was the build with the change. An
effect of the order would show in both runs alike, so neither run can tell it from an effect of the
change. In this run the managed face changed by −7.7% over the four queries that ran the build before the change first,
and by −1.6% over the other four; the earlier run shows no such split.

The first sample of the face that goes first is usually the slowest, as it loads caches, so the
changes leave the first samples out. All digests of a query are equal on both faces and both builds;
q26 returns no rows, so its digests show little.
Both faces launched the same number of workers on each query, on both builds.

## Method

- **Builds.** Release builds, extension 0.11. The two commits differ by #668 alone.
- **Samples and order.** As in the earlier receipt: `tpcds_sweep.py`, three timed samples per arm with one
  unrecorded warm-up after the first. For each query both builds ran one after the other, each on a
  restarted server; the build and the face that go first alternate. Both builds were timed with
  the runner of `71a13a1a102e`. The cache state is not controlled.
- **Tables, server and host** are the earlier receipt's. There is no CPU profile this time.
- **Reservation.** From 06:42 UTC to 07:29:52 UTC, when it was given back: builds from 06:42:35 to 06:53:51,
  timed part from 06:54:17. The
  other sessions confirmed before the timed part that they ran nothing on the host. The owner's own services
  kept running, among them another PostgreSQL server in steady light use, and the object store.
  Everything outside the measured server used 1.1 CPUs on average and 2.7 at most.

## Cost

RULES §10.1. Priced as one start of the model's reference instance (`r8id.4xlarge`, us-east-1)
for the timed part, its quiet wait included and the builds not.

| Billed interval | Logical GETs | Compute, Spot | Compute, On-Demand | Estimated S3 requests | Root volume | Subtotal, Spot | Subtotal, On-Demand |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 2,135 s | 20,675 | 0.2752 USD | 0.7891 USD | 0.0083 USD | 0.0021 USD | 0.2856 USD | 0.7995 USD |

Prices, route and missing inputs are the earlier receipt's: wire GET, HEAD and LIST attempts were
not counted, storage and the services around it are not priced, and the instance is a reference, not
a declared allocation. One charge covers both builds and both faces, so no cost claim is made for either.

All samples are in [the JSON record](managed-narrow-rows-merged.json), which defines its numeric fields.
