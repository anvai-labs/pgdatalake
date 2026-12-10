# Planner statistics sources

Where the planner's statistics for a lakehouse foreign table come from, and what each source can be trusted for. `lakehouse.stats_source` (`USERSET`) selects the source per session. The default is `recorded` until the per-backend memo makes `dynamic` cheap enough to be the default.

| Source | Supplies | Plan-time cost | Drifts |
|---|---|---|---|
| `recorded` | `pg_statistic` as `ANALYZE` wrote it (spec 19 §6.5) | no request to the table's origin | with the table, until the next `ANALYZE` |
| `dynamic` | the snapshot's manifest metrics: row count, null fraction, bounds, and the distinct count of a dense integer or date column; recorded statistics for everything else | one scan session per table per plan: two catalog requests (configuration, load-table) and one metadata, one manifest list and one manifest per data file (a twenty-file table: 22 object requests) | not for what the metadata supplies: it is the metadata of the snapshot being planned |

The statistics are a planning input only (spec 19 §6.1): they change estimates, never rows. The composed metrics are the [core export](../19-query-shape-taxonomy-and-cost-model.md#4b-physical-and-storage-statistics-catalogue-l0-collector) of spec 19 §4b.

## What a table's attribute receives

Per attribute, the provider builds one `pg_statistic` tuple for the planning cycle.

| Quantity | From the metadata, when | Otherwise |
|---|---|---|
| Null fraction | every data file reports a null count: `1 − non-null / records`, with non-null the smaller of the value count and `records − nulls`, since some writers count nulls as values | the recorded null fraction, else zero |
| Bounds | every data file reports both bounds, decodable for the attribute's type: `int2`, `int4`, `int8`, `date`, `time`, `timestamp`, `timestamptz`, `float4`, `float8`, `numeric`; string, uuid, fixed, binary and boolean bounds are never decoded | none |
| Distinct count | the bounds bound it exactly: a dense `int2`, `int4`, `int8` or `date` column takes the smaller of its range and its number of values; any single-valued column takes one | the recorded count, else core's default |
| Histogram | 101 evenly spaced points between the bounds, for every bound type with a sort operator, when no recorded most common values stand: the synthesized histogram spreads the non-null values evenly over the whole range, and a histogram must exclude the MCV values | beside recorded most common values the recorded histogram; else none |
| Most common values | one value for a single-valued column, with the non-null fraction | the recorded list, else none |

A file without bounds for the attribute leaves the bounds declined for the whole table: a partial bound is an estimate, never a fact. A foreign column whose type does not match its field's Iceberg type keeps the recorded statistics.

The synthesized histogram knows the range, not the shape: it assumes the non-null values spread evenly between the bounds. On a skewed column that misestimates a range by the skew's measure (an eighty-percent cluster of four values put a range over the rest at five times the truth), which is why the recorded shape stands whenever `ANALYZE` supplied one. Recorded slots other than the most common values and the histogram (correlation, most common elements, distinct-count histograms) are not carried: a foreign table has no index correlation for them to inform.

The table's row count under `dynamic` is the metadata record count, whether or not the table was analyzed: `lakehouse_GetForeignRelSize` takes it from the same fetch, with `lakehouse.plan_rows_scale` and `lakehouse.plan_rows_max` applied as in the operator's metadata mode, so a table `ANALYZE` never touched is sized for a parallel scan too. The row count excludes nothing: position deletes still count, as the manifest does.

A format layer that cannot supply column metrics reports no file with metrics, and the same fallback chain applies.

## Conduct

- **Fetch once per table per plan.** Statistics are held for one planning cycle in a memory context of their own, keyed by relation and snapshot selector, so a table referenced six times costs one fetch. The scan session is released as soon as its numbers are copied.
- **Fail open.** An unreachable origin, a missing object or a missing user mapping (SQLSTATE classes 08 and `42704`) leaves the table with the statistics `recorded` would give. A typed unsupported result from the unfiltered estimate session also leaves the estimate unavailable. Required row scans, COUNT and explicit statistics inspection enforce their own admission checks. PostgreSQL privilege errors and pending cancellation propagate. Unscoped remote errors retain the legacy transport classification. A pending cancel during an unscoped origin call is checked when control returns to PostgreSQL.
- **Decline** whole-row references, system columns, CTE and subquery outputs, sampled or security-barriered relations, inheritance parents, and bound or scoped attachments, which planning never contacts.
- **Release under core's rule for `pg_statistic`.** A caller may read the values only if it may select every row of the column (`all_rows_selectable`); otherwise only leakproof operators see them. A column the caller may not reference is refused by the permission check itself, and behind a security-barrier view the base relation is checked as the view owner, as core checks it. The fetch itself runs with the calling user's server options and user mapping, as the scan will; a caller without a mapping plans on the recorded path.
- **End with the cycle.** The planner hook wraps the cycle so that a planning error releases the statistics too; each caller receives a private copy of the tuple.
- **Snapshot.** The statistics are those of the snapshot the plan selects, a time-travel selector included. A commit between planning and execution is the ordinary anomaly of a plan.

## Limitation

The hooks exist in a backend only once the library is loaded. With `shared_preload_libraries = 'lakehouse'` every backend has them from its first statement. Without it, `SET lakehouse.stats_source` succeeds as a placeholder and the first statement of a backend plans without either hook.

The stock and fork FDWs exercise optional-estimate fallback on a pinned mixed-format inventory. The fixture loads the planner hooks before EXPLAIN. It checks recorded and dynamic statistics with both row-estimate modes, compares exact results to Trino, and counts object-store requests. With both optional providers enabled, a declined dynamic estimate triggers a single inventory fetch per planning cycle. [Mixed-format qualification](02f-file-reader-dispatch.md#mixed-format-inventory-and-planner-statistics)

## Observability

`lakehouse.column_stats_view(regclass)` returns one row per attribute whose field reported metrics: the type code, the counts with their coverage, and the bounds rendered through the attribute's own output function. It reaches the table's origin as `lakehouse.scan_files` does, so `EXECUTE` is revoked from `PUBLIC`, and it requires `SELECT` on the table besides: the counts and bounds describe the table's rows. An unavailable fetch is logged at `DEBUG1`.

## Tests

`fdw-dynamic-stats-check.py` builds a twenty-file table of one day per file and pins:

- recorded and never analyzed: the 1,000-row default; dynamic: 5,000 rows for one day of twenty, a tenth for the nulls, the whole table for the single value and one row for any other, a hundredth for a dense integer value, a range and a decimal range within their tolerances, the default where neither source knows;
- semi, anti and inner joins on a dense key: 500 rows on the default estimates against 100,000, 1 and 100,000 from the metadata, with the same result rows (the anti join returns 0);
- a sparse key whose range is seven times its values: a self-join estimates 100,000 rows, the distinct count capped at the values;
- the view's counts and bounds for the wide table's types, string and boolean bounds left empty, and `EXECUTE` denied to a role that may enter the schema;
- a second table for `smallint`, `time`, `timestamptz` and a decimal running negative: bounds of 0…99, 00:00:01…00:16:40, a session-spelled timestamp range and −499.00…500.00, with equality and range estimates within tolerance;
- a 4-byte bound written before its column was widened to `bigint`;
- a file without finite bounds: the bounds decline and the default selectivity returns;
- the request ledger, as exact tuples: no request while planning under `recorded`; under `dynamic` 2 catalog and 22 object requests for one table, the same for a table referenced twice, 4 and 25 for two;
- a dead origin planning as `recorded` does; a planning error leaving no context behind and the next statement served;
- statistics only for what a role may read: a granted column is estimated from the metadata, an ungranted one is refused (`42501`);
- recorded most common values standing in for the text column under `dynamic`; the exact null fraction with recorded statistics present;
- beside recorded most common values, the recorded histogram: a range over the non-common values of a skewed column estimates 1,020 rows under `dynamic` for a truth of 1,020 (the recorded source gives 1,029; the synthesized full-range histogram beside the common values gave 524);
- a file committed after `ANALYZE`: the metadata moves, the recording does not.

## Next

A per-backend memo keyed by the catalog's metadata location, so that a statement pays the catalog configuration and load-table requests only and the three object requests are skipped while the pointer is unchanged. A commit is a miss by construction. With it the default becomes `dynamic`.

[Provider](../../../src/backend/access/lakehouse/fdw_stats.c) · [Core export](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/stat_bounds.rs) · [Fixture](../../../src/test/lakehouse/fixtures/fdw-dynamic-stats-check.py)
