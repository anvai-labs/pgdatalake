# SF10 equal-count result audit · 2026-12-21

Select the 29 [archived pairs](cohorts.csv) with two ok statuses,
equal counts and different digests. Query numbers here are file
ordinals in `queries99`. The [comparison](equal-counts.csv) uses
[typed results and input metadata](equal-counts.zip) from a local
replay on regenerated data.

All 29 PostgreSQL results matched their archived counts and digests.
DuckDB matched 27. Its q9 and q31 digests changed. Do not infer the
historical values of those two results from this replay. Check both on
the original pinned inputs. A matching digest alone cannot establish
snapshot identity.

## What differed in the replay

* q14, q38, q52 and q79 agreed by value in returned order. The digest
  distinguishes decoded types. For instance, q52 returned 215890 as
  PostgreSQL numeric and DuckDB HUGEINT.
* Another 15 agreed in order after converting decimals to binary64.
* Ten still differed. Comparing the converted numbers at the same row
  and column, the largest difference was one step between adjacent
  binary64 values for q9, q21, q31, q39, q61, q63, q87 and q102,
  and two steps for q34 and q62.

Every unequal value before conversion was PostgreSQL numeric against
DuckDB DOUBLE. This describes the observed order only. Ties may come
back in another order. Neither conversion nor a distance threshold
replaces the typed digest gate. Keep the historical cohorts unchanged.

## Reading the files

The CSV gives replay row counts and an archive flag per engine (1 when
both the count and the typed multiset digest match its archived arm).
For each comparison, pg_only and duck_only count surplus rows with
multiplicity in each direction. Sequence is 1 for identical lists.
Exact compares decoded values across types with no rounding, including
the exact value of each binary float. Nulls compare equal here. Float
applies `duckdb_tpcds.normalize`, converting decimals to binary64 and
leaving integers alone.

Each query has a pg and a duck JSON file with the executed SQL hash,
column types (PostgreSQL OIDs or DuckDB names), digest and fetched
rows in order. Decimal objects use a numeric key with a string value.
Use Python float for JSON fractions and exponents. The digest uses
`pinned_receipt.result_digest` before conversion. To verify the
comparison from the repository root without either database, run

```sh
python3 -B -m unittest discover -s scripts/perf \
  -p test_native_result_audit.py -v
```

## Repeat the local control

Use the source revision in `inputs.json` with Python 3.12, DuckDB 2.0.1,
psycopg2-binary 2.9.13 and stock PostgreSQL 19.0 on macOS arm64.
The manifest includes binary and DDL hashes. These were heap queries
and DuckDB views, with no Iceberg scan or timing comparison.

1. In a fresh DuckDB database named generated, set threads to 4 and
   memory_limit to 8GB. Load tpcds and run `CALL dsdgen(sf=10)`.
2. For each of the 19 tables in the manifest, select every row from
   `generated.main` with the columns in schema order, casting each to
   its listed type and retaining its name. Use that projection as a
   temporary DuckDB view named for the table and export the projection
   to CSV without a header, with null marker `\N`. The manifest records
   row counts and SHA-256 of the exported bytes. Export order can vary.
3. In a UTF8 PostgreSQL database with C locale, COPY each CSV into an
   unlogged heap with that schema. Check counts and ANALYZE. Disable
   JIT and parallel workers per gather, set work_mem to 128MB and
   statement_timeout to 300s.
4. From `scripts/perf`, use `tpcds_sweep.query_texts` on the selected
   files in ascending order. Run DuckDB first using the SQL returned
   by `duckdb_tpcds.query_record(n, source, 4, None)` (only q94 changes,
   quoting the at alias), then PostgreSQL with the source text.
   Fetch all rows using the Python drivers. The initial PostgreSQL
   attempts for q14 and q38 hit the timeout. Their files record those
   failures and use separate retries with enable_nestloop off for
   the comparison. This switch was diagnostic only.
