# Stock reader against native copies · TPC-DS at SF10 · 2026-12-25

The [R1 gate](../../12-roadmap.md#release-trains) asks that each TPC-DS query
on stock PostgreSQL 19 return the row count and typed digest that native
PostgreSQL tables return for the same pinned SF10 data. This receipt records
one run of that comparison. It does not close the gate.

Of the 103 statements in [the query set](../../../../scripts/perf/tpcds/queries99),
95 return the same row count and digest on the Iceberg foreign tables and on
the native copies at SF10. The other 8 were compared at SF1 only, where they
are equal too. No statement differs at either scale. The figures are in
[the data file](stock-heap-equality-sf10.json).

## What was compared

- **Build.** PostgreSQL 19.0 from the commit CI pins, with the stock package
  (`0.1-fdw`) built from `lakehouse-dev` at `345f0db7b942`. Later commits were
  not run.
- **Iceberg side.** 24 foreign tables over the SF10 TPC-DS tables of a
  Lakekeeper catalog on S3-compatible storage; for the SF1 statements, the
  same over SF1 tables.
- **Native side.** One unlogged table per foreign table, filled with
  `CREATE TABLE ... AS SELECT * FROM` the foreign table, analyzed, with no
  index. 191,496,668 rows at SF10 and 19,501,555 at SF1.
- **Statements.** Each file ran once per side with two workers per gather,
  256 MB of `work_mem` and JIT off. No time was recorded.
- **Digest.** `result_digest` of [`pinned_receipt.py`](../../../../scripts/perf/pinned_receipt.py):
  SHA-256 over the sorted rows with their multiplicities and decoded scalar
  types. The column type list was compared as well.

## The 8 statements compared at SF1 only

| Statement | Native copy at SF10 | Foreign tables at SF10 |
|---|---|---|
| q1, q15, q17, q38, q98, q99 | did not finish under its cap | finished |
| q4, q11 | did not finish under its cap | did not finish under its cap |

The caps were 300 s in the first pass, then up to two hours for q1, q4 and q11
on the native side, one hour for q17, q38, q98 and q99, and up to 67 minutes
for q4 and q11 on the foreign side. q15's second attempt on the native copy, with a two-hour
cap, was stopped by hand part way. The native copy has no
index, so a statement that does not finish there says nothing about the
extension.

## What this does not show

- **The native copy is not an independent reference.** It was filled through
  the extension's own full scans. The comparison therefore checks filters,
  pruning, pushdown, joins and aggregation over the foreign tables against
  the same rows read once in full; it would not see an error that a full scan
  itself makes. No second reader checked the rows or the counts.
- **Row order is not checked.** The digest sorts the rows. Ties at a `LIMIT`
  were not judged by the [result reference](../08c-tpcds-hotspots.md#returned-values-and-performance-qualification);
  every statement with a `LIMIT` happened to return equal row sets.
- **The pin was re-read for 22 of 24 tables.** Their snapshot IDs after the
  run equal those before it. For `inventory` and `ship_mode`,
  `lakehouse.table_health` answered before the run and refused with `0A000`
  after it; their row counts still equal the native copies. The foreign
  tables name no snapshot, so nothing but the unchanged IDs holds the pin.
- **Eight statements have no SF10 comparison**, and q4 and q11 did not finish
  on the foreign tables at SF10 within 67 minutes at two workers.
- **One build, one run, PostgreSQL 19 only**, on a shared workstation beside
  other work.
