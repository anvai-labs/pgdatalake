# Stock PG19 grouped CTE comparison at SF10

[Measurement data](stock-cte-sf10.json) ·
[Result contract](../../08c-tpcds-hotspots.md#returned-values-and-performance-qualification) ·
[Earlier stock comparison](../stock-heap-equality-sf10.md)

On 25 December 2026 the stock reader returned the ordered native answers
for both previously incomplete foreign statements with the existing
`lakehouse.cte_pivot` switch enabled. Both default attempts reached
their 90 s statement timeout. These are file ordinals in the
[103-statement corpus](../../../../../scripts/perf/tpcds/queries99).

| SQL ordinal | Stock default, one attempt | Pivot median, three runs | Pivot min–max | Native reference, one run | Rows |
|---|---:|---:|---:|---:|---:|
| 4 | Timeout | 16.277 s | 13.578–16.493 s | 19.028 s | 100 |
| 11 | Timeout | 7.138 s | 7.069–9.660 s | 55.227 s | 100 |

The two default runs are censored. A cap cannot supply a speedup ratio.
The extension still defaults to off. This comparison exercises an opt-in
path and leaves the full release-candidate comparison open.

## How to repeat the comparison

1. Use stock PostgreSQL 19.0 and the PGXS release build of extension
   `0.1-fdw` at the commit in the data. Use an isolated database with C
   collation. The local Linux fixture used Lakekeeper and S3-compatible
   storage. The [independent input receipt](https://github.com/anvai-labs/pgdatalake/blob/1124164a5624b0a45c969ea429990e130df4371c/specs/lakehouse/modules/fixtures/stock-native-inputs-sf10.json)
   records a PyIceberg load into ordinary tables. This test used a copy
   taken while that database was stopped. Its input receipt SHA-256 is
   in the data.
2. Create foreign tables with the same columns as the native tables
   using `LIKE`, in a separate schema. All 137 columns matched on ordinal,
   name, type, type modifier and collation. Set the explicit `snapshot_id`
   in each table's options. Check the catalog's table UUID, snapshot,
   schema ID and metadata location hash against the native input receipt
   before the experiment. Check each resolved snapshot with
   `lakehouse.table_health`. The server used ordinary catalog options.
   After the run all five identities and resolved snapshots again matched.
   The follow-up check waited for separate rig activity to finish.
   UUID checks were external to the FDW. The observations do not establish
   an atomic snapshot across tables. Run ANALYZE on the foreign tables.
3. Use a fresh read-only connection per plan or run. Load the module with
   `SELECT lakehouse.version()` before planning. Select the schema using
   `search_path`. Use dynamic statistics, 256 MB work memory, up to two
   workers per gather, JIT off and CTE predicate pushdown off. Change only
   pivot in the foreign pair. For the independent native answer discourage
   nested loops with `enable_nestloop=off` and allow 150 s. The native
   execution serves only as a result reference.
4. Collect separate verbose JSON plans with a 30 s cap. Run each original
   SQL file unchanged. Reverse first-arm order between the two ordinals.
   After a timeout take no further samples of that arm. Collect two more
   samples for each completing foreign arm. The JSON records the actual
   order. Time execution through full fetch, then compute both hashes with
   [result_fingerprints](../../../../../scripts/perf/pinned_receipt.py).
   Compare PostgreSQL type OIDs as well. Both queries sort by every output
   column. Under C collation a tie at row 100 exchanges identical output
   values. The order comparison here does not generalize to partial orders.
5. Run a separate verbose JSON EXPLAIN ANALYZE with buffers, node timing
   off and a 90 s cap for each pivot plan. The first EXPLAIN and this
   later execution are separate plans. Node counts in the data include
   producer joins. Row counts are per loop, and a LIMIT may stop demand
   early. Temporary block totals are from the root.

## Interpretation

Pivot produced filtered aggregates. Five nested loops on ordinal 4 and
three on 11 gave way to merge joins. In the analyzed pivot plans the
outermost merge joins estimated 140,821,489,951,070 and 5,520,048,775
rows respectively. Each produced 101 rows before the LIMIT stopped
demand. Dividing the estimates by 101 would give a misleading error
ratio. Measure unconstrained demand before calibrating cardinality.
The roots reported 250,377 and 143,062 temporary blocks written
respectively, with 8 KiB blocks. These counts include work below the
joins. They cannot attribute spill to a particular node.

Two additional controls cover plans only. On ordinal 78, a similar
shape using MAX and explicit year filters, pivot produced filtered
aggregates. Ordinal 2 kept the same node counts, largest join estimate
and root cost with no filtered aggregates either way. No timing or
returned-value claim applies to the controls.

The first stock plan is sensitive to when the library loads. These
observations cover explicit loading only. Stock lacks the fork's CTE
statistics hook. The next experiment should compare group-key estimates
and temp work on the same pins with complete consumer demand before
changing defaults.

The stock comparison predated the sweep's final settings list. The
row-estimate mode, scale and ceiling, nested-loop guard and join-count
controls in `unrecorded_settings` were not observed. Their effective
values cannot be inferred from defaults. The row scale and ceiling
can affect dynamic planning. Capture these settings explicitly on
replay before attributing differences between builds.

These timings include uncontrolled cache and host load. The database
also performed background maintenance. The stock experiment used a
local driver with the sweep's typed hash helper, outside the fork's
request ledgers. Physical GET, HEAD and LIST attempts, bytes and billed
launch inputs are unavailable. No request, transfer, compute cost or
live cloud claim follows. Keep these observations separate from the
earlier 95 matched pairs on a different build and reference.

The [offline audit](../../../../../scripts/perf/test_native_result_audit.py)
checks the SQL hashes, pins, plans and sample comparisons against the
recorded evidence.
