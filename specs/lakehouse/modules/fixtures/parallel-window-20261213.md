# Demand, cache lifetime and range traffic · 2026-12-13

Local fork on #307 at 4ade2d8e4a3 with this reader change. Use a disposable
preloaded cluster over a Unix socket with at least five available CPUs,
three available workers and recorded statistics. Run
[`python scripts/perf/parallel_window_probe.py`](../../../../scripts/perf/parallel_window_probe.py)
with psql, psycopg2, PyArrow and the fixture dependencies. It creates and
removes a private database. The HTTP fixture holds its objects in memory.
[All 18 executions and settings](parallel-window-20261213.jsonl)

The same connection executes each cell twice. Each query returns 480,000
rows by count, score sum 115,199,760,000 and three distinct labels. Check
the worker launches on the very execution that materializes the answer.
Each execution reads 2,887,776 range bytes from twelve 40,000-row files,
plus three whole objects (metadata, list, manifest) and two REST GETs.
The recorder accepts only the named paths and GETs. No HEAD or bucket LIST.
Counts in each cell are first execution / immediate repeat.

| Window | Serial | 2 launched workers | 3 launched workers |
|---|---:|---:|---:|
| budgeted | 29 / 29 | 39 / 39 | 44 / 44 |
| on | 26 / 26 | 30 / 30 | 32 / 32 |
| bulk | 24 / 24 | 24 / 24 | 24 / 24 |

Four participants on budgeted opened four files with seven GETs each and
eight files with two each. Bulk used two per file. Launch does not guarantee
a file claim. The exact participant split may vary by scheduling. The working
set of 2,887,824 bytes fits in the fork's 256 MiB cache. The leader retained
zero entries at statement end, even in serial. A warm origin can answer the
same HTTP request from memory. It still receives that request.

## Signed decoder controls

From the Rust workspace run `cargo test -p pgdatalake-core --lib bulk_first_file_cost -- --nocapture`.
The signed HTTP fixture reopens identical bytes twelve times with no block
cache. Simulate the first three or four cold opens and check every returned
value. With three disjoint columns the budgeted counts were 69 and 76.
Bulk used 48 each and 4,921,536 bytes versus 4,860,500 for budgeted at four.
Five touching columns gave 69 and 84 versus 24 each. Bulk used 7,904,736
bytes versus 7,899,284 at four. The suffix may cover unrelated regions.

Stopping after one physical batch took 8 GETs and 50,343 bytes on off and
budgeted versus 4 and 410,128 on bulk. Substituting budgeted for bulk fails
the first-pull control. Without footer overlap reuse the adjacent-column
test observed [247580,263964) and [4,262500), duplicating 14,920 bytes.
The live PostgreSQL three-worker bulk probe before reuse read 3,080,652
range bytes. The signed embedded wave fixture distinguishes an empty,
fully deleted first task from a delivered batch followed by EOF.

These local controls establish a mechanism. They do not isolate the cause
of q9 across builds, measure service latency, or imply a production cost
saving. Repeat the same-build worker matrix on pinned SF10 with matched
settings, including early close and byte counts, before changing defaults.

## Cache capacity and small decoder controls

The same script with `--capacity` runs two scans inside one statement on
16 files (36,491,978 bytes) with the same aggregate checked twice. On the
original hook the baseline and 32 MiB assignment both fetched 36,747,914
range bytes despite different SHOW values. After connecting the shared
assignment hook, 256 MiB, 32 MiB inside SET LOCAL and 256 MiB after rollback
fetched 36,747,914, 73,495,828 and 36,747,914 range bytes respectively.
This demonstrates eviction and reuse in one statement. No process-shared
or persistent Parquet storage took part.

The independent small-batch probe at 512 rows observed [199813,216197)
followed by a redundant [206874,215106). The push decoder now consumes
the fully covered pair in one GET. At 1024 and 1025 rows the second GET
ends before the tail. Both bulk first opens and budgeted later opens
check all values against the generator.
