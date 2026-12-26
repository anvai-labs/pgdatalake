# Independent native SF10 inputs for R1 · 2026-12-25

[Input receipt](stock-native-inputs-sf10.json) ·
[Earlier comparison](stock-heap-equality-sf10.md) ·
[Result rules](../08c-tpcds-hotspots.md)

## Scope

On a local Linux rig, stock PostgreSQL 19 received 191,496,668 rows
in 24 ordinary tables from PyIceberg. All 24 current snapshot IDs
matched the **before** list from the earlier comparison. The table
UUID, snapshot ID, current and snapshot schema IDs and metadata
location hash matched at the two observations for each table, including
`inventory` and `ship_mode`. The hash covers the location string.
It says nothing about the bytes stored there.

These are fresh observations. The earlier run did not establish its
two missing final pins. It supplied snapshot IDs and row counts,
without UUIDs. The new observations cannot prove historical UUIDs,
continuous stability between calls or an atomic catalog snapshot
across tables. No queries from the 103-statement comparison were
qualified by this load. R1 stays open.

## Method

Use an empty disposable UTF8 database and an authorized PyIceberg
catalog with access to the pinned Iceberg tables. Set PostgreSQL
connection parameters outside the source tree. Use the versions in
the receipt. The loader accepts a configured catalog name and a
single namespace component. From the repository root run

```sh
python3 scripts/qualification/stock_reference.py "$CATALOG" "$NAMESPACE"
```

The rig called the same `build` function with a Lakekeeper catalog
adapter that used the fixture's reachable S3-compatible endpoint
for file reads. It supplied client settings outside the repository.
The catalog and store versions were not recorded. The source hash
identifies [the input file](stock-heap-equality-sf10.json).
The recorded load derives the input list and digest from one read.
It repeats the load after adding the schema check below.

1. Load all table bindings before copying. Compare every current
   snapshot with the expected ID. Pass the ID to each scan. At both
   observations require the snapshot schema ID to be present and
   equal to the current schema ID. All were zero here. A field can
   be dropped and replaced under the same name without changing the
   snapshot. A historical projection could then supply a different
   value. This fixture declines such schema changes.
2. Stream Arrow batches as UTF8 CSV to PostgreSQL COPY. Quote every
   valid field to distinguish empty strings from NULL. Derive the
   flat SQL columns from Iceberg, keeping the four declared varchar
   widths on `ship_mode`. Verify the PostgreSQL column definitions,
   ANALYZE and check the native row counts. The first exploratory
   load used text for those four fields and was cancelled. Its
   transaction rolled back before the corrected load.
3. Reload all catalog bindings before commit. A missing table,
   changed identity or count discrepancy aborts the transaction.
   The loader creates `r1_native` and refuses an existing schema.
4. For this run, compare the returned column list with the ordered
   names and formatted types from the rig's existing PostgreSQL
   foreign tables. All 435 matched. This separate check read
   `pg_attribute` and used `format_type` with each type modifier.
   The attachment declarations describe the rig at this check.
   Verify them again for the candidate used in a query run.

The JSON records inputs and counts. It contains neither row data
nor a digest of the full tables. The result comparison must still
fetch both sides, check typed values, judge order and LIMIT ties,
and record incomplete statements.

## Replay

```sh
python3 -B scripts/qualification/test_stock_reference.py -v
```

The offline checks compare the archived bindings, snapshot IDs and
counts and verify the source file digest. Set `R1_TEST_DSN` for a
disposable UTF8 PostgreSQL 19 database to run the small integration
fixtures too. The stock CI job supplies PyIceberg with SQLite and
Arrow support, PyArrow and Psycopg. It exercises the loader without
a remote catalog or the SF10 data.
