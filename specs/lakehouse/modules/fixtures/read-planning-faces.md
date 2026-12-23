# Shared read planning · managed and foreign faces · 2026-12-18

[Spec 22 "Read planning"](../../22-managed-vs-fdw-shapes.md#read-planning-one-model-two-owners-2026-12-17).
The same SF10 rig twice: release builds of `lakehouse-dev` `ae0ca60ac16`
(before) and of this change `624f5cd9aeb` on base `94bc1c241a6` (after).
These receipts establish plan parity and measure what it changes. They
make no claim that the two faces run at the same speed.

## Method

- One database holds both faces of the rig's 29 SF10 foreign tables: the 24
  TPC-DS tables, plus five rig-only projections that these queries do not
  read (`catalog_returns_cr2` 3 columns, `customer_c` 2, `date_dim_d` 2,
  `store_sales_full` 6, `web_returns_wr2` 3). Schema `fdw` holds the foreign
  tables. Schema `managed` holds managed twins created with the exact column
  types (`format_type(atttypid, atttypmod)`, none differing) and attached
  with `lakehouse.attach_table`. The rig's tables have 451 columns: 16 in the
  projections and 435 in the 24 TPC-DS tables, whose rig `ship_mode` has 16
  columns. That is `SELECT count(*) FROM information_schema.columns WHERE
  table_schema = 'fdw'`.
  Neither is analyzed; `stats_source = dynamic` sizes both from the
  snapshot.
- Two arms differ only in `search_path`. `tpcds_sweep.py` interleaves them
  in one pair pass and compares result digests. Each arm gets one warm-up
  and at most three timed samples (RULES §10), with EXPLAIN ANALYZE
  captured per query.
- A quiet gate preceded each pass: load below 3 and no compiler, for six
  20-second checks in a row. Load averages during the passes were 0.4–2.4
  (before) and 1.3–3.4 (after).
- Plan shapes are compared after normalizing scan node names and dropping
  annotation lines (`Lakehouse …`, `Iceberg …`, `Projection`, `Pushdown`).

## Plan shapes

Differing plan lines between the faces:

| Query | Before | After |
|---|---:|---:|
| q22 | 0 | 0 |
| q30 | 0 | 0 |
| q60 | 14 | 0 |
| q68 | 88 | 0 |
| q72 | 60 | 0 |

Before, the managed scan cost about a seventh of the foreign scan for the
same rows. The planner therefore ran `customer` and `customer_address`
serially in q72, placed q60's semi-join above the Gather, and reordered
q68's hash joins.

## Timings

Median seconds over three samples, with result digests equal on all five
queries in both passes:

| Query | Before: foreign | Before: managed | Ratio | After: foreign | After: managed | Ratio | Managed workers launched, before → after |
|---|---:|---:|---:|---:|---:|---:|---|
| q22 | 0.90 | 2.85 | 3.2× | 0.88 | 2.88 | 3.3× | 3 → 3 |
| q30 | 2.41 | 8.10 | 3.4× | 2.48 | 8.06 | 3.2× | 0 → 0 |
| q60 | 4.41 | 11.66 | 2.6× | 4.27 | 6.10 | 1.4× | 0, 0, 0 → 3, 2, 1 |
| q68 | 6.61 | 16.36 | 2.5× | 6.47 | 15.65 | 2.4× | 0, 0 → 0, 0 |
| q72 | 2.52 | 7.39 | 2.9× | 2.51 | 2.94 | 1.2× | 0 → 2, 3 |

The foreign face launched the same workers in both passes.

## What remains

- **q30, q68: 0 workers.** The managed executor hook runs a statement without
  parallelism when any managed scan in its plan is serial. Both plans still
  hold one. q60 and q72 no longer do, so their Gathers launch.
  [Follow-up measurements](serial-managed-scan-beside-parallel.md) show q30
  launching workers on the measured build. Its q68 result is historical:
  the code merged with it kept q68's recorded managed init-plan shape serial,
  until [follow-up 8](../../22-managed-vs-fdw-shapes.md#follow-up-slices-2026-12-04).
- **q22: no completed join bound.** The foreign scan of `inventory` skips
  132 of 145 files with the join keys the hash side observed. The managed
  scan reads all 145, about 33.3 million rows per process against 3.0
  million.

Both are execution-side and have their own slices.
