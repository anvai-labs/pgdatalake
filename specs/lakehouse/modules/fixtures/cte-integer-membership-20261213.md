# Integer membership in grouped CTEs, 2026-12-13 UTC

[Spec 19, entry 3](../../19-query-shape-taxonomy-and-cost-model.md#postgresql-hosts-for-entry-3)
covers the planner. The reader receives the same typed predicate as before.
These receipts establish eligibility and ordered result parity on small
synthetic inputs. They do not measure SF10 latency or remote I/O.

On the 62f896ff05a baseline the new SQL regression raised
`unexpected pivot for 1999+1`. Both fork and stock tests of the
[unchanged query78](../../../../scripts/perf/tpcds/queries99/query78.sql)
reported `cte-pivot: declined: volatile or unsupported function`.
The parser widened an integer sum in the bigint membership list.
The same query uses fixed-scale numeric MAX.

The changed C object was compiled and relinked with the existing fork
and PG19 builds. Each run used a disposable Unix-socket cluster. The
stock test served Iceberg fixtures on loopback. Run the SQL test through
`pg_regress` with the lakehouse extension, both fork scripts from
`src/test/lakehouse/fixtures`, then the stock script on the PG19 package.

* `cte_pivot.sql` passed both with and without preload after the test loaded the planner hook explicitly. The implicit case folded and the explicit
  expression cast declined. The previous library failed the implicit case.
* `cte-pivot-check.py` passed. It checks the SQLSTATE 22003 overflow
  refusal, dynamic and unsupported operands, nulls and floating extrema.
* `cte-pivot-parity.py` compared each ordered result to DuckDB 1.4.4
  with hash aggregation and folding independently on and off. Enabled
  plans required a merged fold. Each query78 result includes all 16
  copies of the shared customer. The row counts include duplicates.

| Seed | query4 | query11 | query78 |
|---|---:|---:|---:|
| 288 | 65 | 19 | 20 |
| 1999 | 65 | 18 | 18 |
| 2026 | 68 | 22 | 24 |

* `stock-pivot-check.py` passed with seed 288, pinned Iceberg reads and
  position deletes. Query78 returned 20 rows with 16 shared copies and
  six foreign scans in the enabled foreign plan. The heap-only,
  unrelated-handler, inherited, partition-parent and materialization
  controls declined. The default remained off.
