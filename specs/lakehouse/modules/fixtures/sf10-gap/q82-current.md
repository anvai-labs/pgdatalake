# SF10 q82 on regenerated Iceberg tables · 2026-12-21

The [archive](cohorts.csv) records a PostgreSQL dynamic timeout for
query file 82. The [small control](diagnostics.md) found no repeated
aggregate for this query. On the current local build the dynamic run
finished within five minutes. Its plan points to a cardinality question
before any further nested-loop work. Neither local run establishes why
the historical execution timed out.

[Plans, results and object counts](q82-runtime.zip) ·
[Original SQL](../../../../../scripts/perf/tpcds/queries99/query82.sql)

## What ran

One instrumented execution per setting, dynamic first. Both used the
catalog FDW with the same seven explicit snapshot selectors. These
were fresh foreign tables without ANALYZE statistics. Recorded therefore
tests the fallback plan. Each recorded scan estimated 1,000 rows.

| Measure | Dynamic | Recorded |
| --- | ---: | ---: |
| Client wall seconds | 34.51 | 77.36 |
| Root temp blocks read | 398,261 | 760,327 |
| Root temp blocks written | 453,329 | 825,796 |
| Signed GETs | 4,255 | 5,724 |
| Response bytes | 468,572,261 | 604,483,166 |
| Hash joins | 6 | 8 |
| Merge joins | 2 | 0 |

Neither plan used a nested loop. All nine foreign scans in each plan
reported zero Iceberg rescan calls. The dynamic plan used three Gather
Merge nodes, each with two workers launched. Eight parallel-aware scans
reported three loops apiece. One date scan ran once. The two partial
aggregates each reported three loops across participants. The two
finalizers and the simple aggregate each ran once. Recorded ran serially
with three hashed aggregates, each executed once.

The dynamic plan joined sales to the date dimension before excluding
returns in each channel. Its catalog sales scan reported a completed
join bound with 365 observed keys and 269 of 340 files skipped by join.
The proxy counted 480 GETs for catalog sales versus 2,060 on recorded,
which joined sales to returns before dates. Parallel backend counters
cover a narrower scope than proxy totals.

The dynamic plan's final store aggregate produced 4,830,296 rows
against an estimate of 41,244. Recorded estimated 200 for the same
output count. Check the filtered date join and estimates of distinct
groups on the same pins with authorized local statistics next. Changes
in join order, worker participation, file skips and spill all matter.
The root block counts include descendants and count transfers of 8 KiB
blocks, not peak disk occupancy.

## Results

Both PostgreSQL runs returned the same typed multiset of 100 rows.
DuckDB returned the archived DuckDB count and digest using the original
generated Parquet inputs. Compare decoded values in returned order.
Only the ratio differed, in 94 positions. Converting that PostgreSQL
numeric to binary64 matched all DuckDB DOUBLE ratios. DuckDB also
returned the two quantity columns as HUGEINT where PostgreSQL returned
numeric. The typed digests remain different. Retain the original
comparison gate and the historical timeout.

## Reproduction notes

Use source `0ad4a73ea7341c690e62edb5bdbf6cc2183376cc` on macOS arm64.
Build with Meson in release mode with datalake and assertions enabled.
Use a private cluster with lakehouse preloaded and its publisher off.
The PostgreSQL records include the installed module SHA-256. Check
the mapped module path and inode with lsof against that file in the
setup and measurement backends on macOS.

1. Start isolated SeaweedFS and Lakekeeper services using the repository
   compose fixture, warehouse smoke and namespace tpcds. Image ID
   prefixes were f26673b1a6c7 and 8a1fca0f0d49, with 32d89e53fae4 for
   the catalog database.
2. Use Python 3.12 and DuckDB 2.0.1 with
   `scripts/perf/gen_tpcds.py`, SF10 and four threads. Select date_dim
   then sales and returns for web, catalog and store in that order.
   Use `scripts/perf/write_tpcds_iceberg.py` with PyIceberg 0.12.0,
   PyArrow 20.0.0 and the default 16 MiB target. Each table had one
   snapshot. Read back the row counts. Snapshot IDs are new for each
   load. Both runs checked the load IDs against the catalog. UUIDs
   and current snapshot IDs still matched on a final catalog read.
3. For the separate DuckDB result, create views over each table's
   generated Parquet glob with four threads and an 8GB memory limit.
   Execute the text from `tpcds_sweep.query_texts`. duck.json includes
   input file hashes. This control does not read Iceberg metadata.
4. Adapt the [q15 harness][plan]
   as described below. Use a fresh database and reader role per arm.
   Keep its catalog FDW mapping, signed proxy, role grants and settings
   apart from selecting the statistics source per arm. Set the timeout
   to 300 seconds and the temp file limit to 16 GiB per process. Allow
   two workers per Gather with 4 MiB work_mem and JIT off. The volume
   had 319 GiB available before the runs.

[plan]: ../../../../../src/test/lakehouse/fixtures/sf10-q15-plan.py

Use query82.sql and the seven generated bindings in place of q15 and
its census. Pass those seven table names to the scan checks. Supply
no expected digest. Retain the fetched temporary result rows alongside
the digest, encoding decimals as objects with a numeric string field.
Use the harness's plain SELECT and temporary heap capture EXPLAINs
before EXPLAIN ANALYZE. Match their plan shapes and check the measured
shape again. The preliminary plans can warm caches. Client time covers
the instrumented statement including result capture. Proxy totals cover
its object traffic, including planning, with zero HEADs in both runs.
They exclude REST catalog calls. Both plans mask the catalog endpoint.

The one-minute host load averages before, between and after runs were
84.82, 77.91 and 40.47. These single local observations under changing
load do not establish a speedup. DuckDB was an untimed result check.
There is no deployment cost estimate. The local runs lack a configured
cloud CPU and memory shape, launch and teardown intervals, dated
regional rates, a complete request ledger and storage and network
billing assumptions.

To check the saved receipt offline from the repository root, run

```sh
python3 -B -m unittest discover -s scripts/perf \
  -p test_native_result_audit.py -k test_sf10_q82
```
