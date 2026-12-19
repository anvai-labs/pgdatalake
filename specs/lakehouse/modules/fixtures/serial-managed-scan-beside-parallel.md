# A serial managed scan beside a parallel one · managed and foreign faces · 2026-12-19

[Spec 22, parity follow-up 6](../../22-managed-vs-fdw-shapes.md#follow-up-slices-2026-12-04).
The same SF10 rig twice: a release build of the tree that shared read
planning (#423, head `c2e145c8223`) makes on `lakehouse-dev` `5ebd7d60f7f`
(before), and a release build of this change on it (after). They were built
as `4ac43a06d77` and `d3d4894121c`, which differ exactly by this change's
six files. [Shared read planning](read-planning-faces.md) had made the two
faces' plans equal. This receipt measures what the change does to the two
queries whose plans still ran without workers on the managed face.

## Method

As in [the read-planning receipt](read-planning-faces.md): one database holds
both faces, two arms differ only in `search_path`, and one pair pass of
`tpcds_sweep.py` runs q30 and q68 with one warm-up and at most three timed
samples per arm (RULES §10), with EXPLAIN ANALYZE captured per query and
arm. A quiet gate preceded each pass (load below 3 and no compiler, for six
20-second checks in a row). Load averages during the passes were 0.8–1.6
(before) and 1.0–2.3 (after). The foreign arm is the control between the
two passes.

## Workers launched

From the captured EXPLAIN ANALYZE, one number per Gather in plan order:

| Query | Before: foreign | Before: managed | After: foreign | After: managed |
|---|---|---|---|---|
| q30 | 3 | 0 | 3 | 3 |
| q68 | 2, 3 | 0, 0 | 2, 3 | 2, 3 |

Before, every parallel-aware managed scan ran in the leader alone, one loop
per scan. After, it runs one loop per process, as the foreign scan does:
four on q30 and three on q68. Both plans hold a serial scan of `store`
beside their parallel part on both faces.

## Timings

Median seconds over three samples, with result digests equal on both queries
in both passes:

| Query | Before: foreign | Before: managed | Ratio | After: foreign | After: managed | Ratio |
|---|---:|---:|---:|---:|---:|---:|
| q30 | 2.36 | 8.51 | 3.6× | 2.37 | 3.25 | 1.4× |
| q68 | 6.06 | 15.63 | 2.6× | 6.10 | 6.80 | 1.1× |

The samples, in their order. q30: foreign 3.47, 2.31, 2.36 and managed
11.11, 8.51, 7.70 (before); foreign 2.54, 2.37, 2.30 and managed 3.31, 3.25,
2.90 (after). q68: foreign 6.52, 5.98, 6.06 and managed 21.30, 15.63, 15.12
(before); foreign 6.10, 6.20, 6.06 and managed 8.03, 6.80, 6.75 (after).

Planning asked the catalog for 15 load-table requests on q30 and 31 on q68,
on both faces in both passes: the early open costs no request of its own.

## What remains

- **q30: 1.4×.** The parallel managed scan is slower per process than the
  parallel foreign scan of the same table. In the captured EXPLAIN ANALYZE,
  `store_sales` takes 1,849 ms per process on the managed face against
  1,223 ms on the foreign face, four processes each; on q68 it takes 2,374
  against 1,912 ms, three processes each. The cause is not established. It
  is a separate slice.
- **q22: no completed join bound**, as in the read-planning receipt.
