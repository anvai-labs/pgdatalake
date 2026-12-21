# SF10 DuckDB result stability · 2026-12-21

The three DuckDB RESULT_MISMATCH entries in [the archive](cohorts.csv)
also produced multiple typed digests on regenerated SF10 data. Numbers
refer to query files, not templates. These local controls identify
differences in this replay. The archive gives only the first DuckDB
digest per query. It cannot tell us which values changed across the
historical samples. Keep all three queries out of timing comparisons
pending a pinned rerun with each sample's rows.

## q42 and q43

All five executions per query returned the same warehouse and item keys
in the same order, with one row per pair and identical months and means.
Only the January and February coefficients of variation (columns 5 and
10) varied. The table counts rows that changed in at least one column.
Runs 1 through 3 used the original query. The last comparison orders
the inputs of stddev_samp by inventory date key, ascending versus
descending, leaving avg unchanged.

| File | Rows | 1 vs 2 | 1 vs 3 | 2 vs 3 | Asc vs desc |
|---|---:|---:|---:|---:|---:|
| q42 | 2533 | 455 | 341 | 481 | 573 |
| q43 | 103 | 8 | 20 | 16 | 32 |

In each comparison above, corresponding coefficients differed by at most
two steps between adjacent binary64 values. The ordered controls show
sensitivity to aggregate input order. We did not trace the input order
of the original executions. None of these runs reproduced the archived
DuckDB digest for its query. Retain exact typed comparison.

## q69

The original ORDER BY sorts on store name and item description. In the
ascending control with the limit removed and both keys below projected,
rows 100 and 101 tie on both original sort fields. Rows 99 and 102
fall outside the tie. Only one slot remains at LIMIT 100.

| Store key | Item key | Revenue | Original runs | Added key order |
|---|---|---:|---|---|
| 52 | 13153 | 0.98 | 2 and 3 | Ascending |
| 82 | 13153 | 6.98 | 1 | Descending |

Adding the store and item keys to ORDER BY in each direction reproduced
the two observed multisets. The other 99 rows match with multiplicity.
Run 1 matched the archived DuckDB digest. Sorting rows for hashing
cannot recover a row excluded by LIMIT. The additional keys are a
diagnostic only. Do not change the benchmark SQL.

## Repeat and verify

The [receipt](stability.zip) contains inputs.json with the source commit,
DuckDB module hash, table counts, schemas and inventory view. Each query
file in the zip holds the three original executions then the ascending
and descending controls. Each record has SQL, output types, fetched
rows and a typed digest from `pinned_receipt.result_digest`. Objects
with a numeric key encode decimals. prefix.json stores the first 102
rows of the extended q69 query and the digest of that prefix alone.

1. Use Python 3.12 and DuckDB 2.0.1 on macOS arm64. Open a fresh
   generated.db, set threads to 4 and memory_limit to 8GB, load tpcds
   and run `CALL dsdgen(sf=10)`. Close and reopen read-only. Reapply
   both settings and run the temporary view statement in inputs.json
   to cast inventory keys as in `gen_tpcds.select_sql`.
2. Execute the saved SQL in file order for q42, q43, q69 and the prefix,
   fetching all rows each time. The original SQL comes from
   `tpcds_sweep.query_texts`. The observed run sequence can vary.
   This control used native DuckDB tables and a view, with no Iceberg
   binding or PostgreSQL execution. No timings were collected.
3. To verify the saved comparisons without regenerating data, run
   the following from the repository root.

```sh
python3 -B -m unittest discover -s scripts/perf \
  -p test_native_result_audit.py -k test_sf10_duckdb_stability
```
