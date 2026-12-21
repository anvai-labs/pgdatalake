# Pinned Iceberg execution of SF10 q15

The archive ranked q15 first by elapsed-time difference among the 68
result-matched PostgreSQL and four-thread DuckDB pairs. The heap control
repeated an inner aggregate 40 times. This experiment asks whether the
current Iceberg paths exhibit that same behavior. It uses the query file
number from this repository. [Historical cohort](README.md) · [Heap control](diagnostics.md#p1--postgresql-plan-capture)

All completed executions returned the same 100-row typed multiset.
Times below are client wall seconds for individual instrumented executions.
MB and GB use decimal units. Every completed arm had zero observed HEADs.
[Seven execution receipts and plans](q15-runtime.zip)

| Attachment and planner setting | Seconds, in run order within arm | GETs | Response bytes | Root temp blocks read / written |
| --- | ---: | ---: | ---: | ---: |
| Scoped FDW | 158.93, 101.28 | 972 | 305,230,268 | 3,896,168 / 3,429,538 |
| Catalog FDW | 11.11 | 1,250 | 300,692,866 | 2,511 / 2,519 |
| Managed cut | 320.13, 243.08 | 58,282 | 7,645,657,350 | 157,118 / 157,126 |
| Managed cut, nested loops disabled | 239.01 | 58,282 | 7,645,657,350 | 157,118 / 157,126 |

## What the scoped FDW did

At `work_mem=4MB`, PostgreSQL estimated 1,000 rows for each of the four
distinct scans of `store_sales`. Each returned 28,800,991 rows. The 24
foreign scans, three aggregates and 19 sorts each executed once. The plan
used nine merge joins, eight hash joins and no nested loops. All 472
examined row groups survived. The reader event counted 972 storage attempts,
matching the signed proxy. The root recorded 29.73 GiB of temp reads and
26.17 GiB of temp writes (8 KiB blocks). These counters sum block transfers over time.
An earlier run hit its 5 GiB temp limit after
78.7 s and 783 GETs carrying 239,320,526 bytes. It produced no result.

A repeat took 101.28 s versus 158.93 s on the first completed run at identical
per-table request fingerprints and temp counts. The full plan reported zero
Iceberg rescan calls on every foreign scan. The elapsed-time variation at
fixed geometry limits timing comparisons across arms.

The dynamic setting permits several sources of estimates. A scoped pin
deliberately avoids origin statistics requests while planning. These fresh
relations also had no local ANALYZE sample. Compare the same role, pins and
resources before and after collecting authorized local estimates. Check plan
cardinality, spill, requests, bytes and digest together. The four distinct
sales scans are a separate opportunity from rescanning an inner plan node.
[Statistics source contract](../../06d-planner-statistics-sources.md)

## Why attachment type matters

The warehouse-resolved catalog FDW returned the same 100 rows in 11.11 s.
Its six Gather nodes each launched two workers. Each parallel-aware
`store_sales` scan reported 9,600,330.33 rows on average across three
participants. Each of its 24 foreign scans reported zero Iceberg rescan calls.
Its root wrote 2,519 temp blocks. The scoped FDW had one
participant and wrote 3,429,538 blocks. The catalog FDW used **more** GETs
(1,250 versus 972) for similar bytes (300.69 versus 305.23 MB).
Differences include estimate availability, join choices, spills and parallel
participation. This comparison cannot assign the time difference to one of
them. Preserve attachment authorization when testing local estimates.

The first managed run returned the same rows in 320.13 s. All 16 table access method sequential
scans, eight custom scans and three aggregates executed once. Two materialized
seven-row date inputs each served 27,690,393 iterations. Their underlying
date scans each ran once. The proxy observed 58,282 GETs and 7,645,657,350
bytes, with 30,091 GETs and 4,701,646,204 bytes on `store_sales` alone.
The managed reader event recorded 472 row groups examined and zero pruned.
With `enable_nestloop=off` on the managed face, two hash joins replaced the
two nested loops and their materialized date inputs. The query returned the
same typed result in 239.01 s. All per-table signed request fingerprints
matched, including all 58,282 GETs, and the root temp block counters stayed at
157,118 read and 157,126 written. This distinguishes a planner opportunity
from a reader opportunity. The managed repeat with both materialized loops took 243.08 s, close to the
239.01 s diagnostic. The observations establish the change in executor work.
They do not isolate its latency benefit. A production decision needs a costed path and
repeated, interleaved timing controls. For managed object I/O, qualify
projection and row-group pruning independently on the same pins.

## Measurement

Build the fork at `db19391a22d652ee1344d8cffe430e477af81a9f` in release
mode. Start a private, preloaded cluster with the SF10 Lakekeeper and S3
fixtures. Supply its connection through libpq, put its `psql` on `PATH`,
and pass the SHA-256 of its installed `lakehouse.so`. Run each face
separately. [Replay fixture](../../../../../src/test/lakehouse/fixtures/sf10-q15-plan.py)

```sh
python3 src/test/lakehouse/fixtures/sf10-q15-plan.py \
  --face fdw --module-sha256 "$module_sha" --output scoped-fdw.json
```

Each face uses a new database and reader role. The fixture checks all five
table UUIDs and snapshot IDs against the committed SF10 census. The scoped
FDW binds both identity and pin. The managed face anchors the enrolled
UUID and snapshot. The catalog FDW resolves the warehouse by name with an
explicit snapshot selector and checks the catalog UUID before execution.
The fixture checks the plan shape of plain SELECT against temporary heap result capture, then
collects node rows, loops and temp blocks with EXPLAIN ANALYZE. It hashes the
typed rows saved by that same execution using the historical multiset digest.
Elapsed time includes planning, execution, instrumentation and temp result
capture. Temp block counters are inclusive of descendants. The signed object
proxy measures the instrumented statement separately from the two preliminary
EXPLAINs. Those preliminary plans can warm metadata and other caches.
The proxy covers
S3 requests during planning and execution of the measured statement. REST
catalog traffic is outside its scope. Reader events cover backend executor
intervals. The catalog FDW parallel plan reports leader-only origin counts
and zero scoped S3 attempts on an unscoped attachment. Use its proxy totals
for statement-wide observed object traffic.
[Snapshot census](../tpcds-hotspots/managed-projection-screen-sf10.json) · [Historical result](cohorts.csv)

Set `--face catalog-fdw` or `--face managed` for the other attachments.
Use `--disable-nestloop` for the managed diagnostic, or `--temp-gib 5 --timeout 300` for the scoped FDW limit test.

The object store was SeaweedFS 4.54 (image ID
`4b42c212543a0acd4c0e675215ecdcaf62a186ef98def76c7e12701871222d15`).
Lakekeeper (image ID
`ecb24b8390cc42700ecc0068a424ac27ead626ab821c3a885860efa297ce9991`)
used PostgreSQL 16. The measured backend mapped the release module with SHA-256
`61b3b7adbf5616d5c75711f8e39428c7484397da55b4b3242ab02336857788b9`.

The archive includes the early scoped FDW temp-limit failure, two initial
compact plans, and four full analyzed plans with buffers, settings and worker
details where available. Public plans replace the catalog endpoint with a
placeholder. Each file records effective reader settings and the backend
module digest. The failure records the estimated plan and observed responses.

These are local observations. The archive used a different build and
connection setup. The local rig has no cloud launch interval, billed instance
shape, regional rate card or provider bill for storage, requests and transfer.
Report observed requests and response bytes for this scope. A deployment cost
or a speedup over the archive requires a matched comparison.
