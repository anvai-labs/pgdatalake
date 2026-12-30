# Repeated protected reads on one connection

[Raw samples and summaries](protected-reuse-20261230.json) · [Protocol](../../03c-managed-rls.md#same-connection-comparison) · [Earlier fresh sessions](protected-reads-20261230.md)

Every managed repeat finished sooner than its first read. The median
paired saving ranged from 43 to 46 ms across the four cases. Repeated
managed reads still took 55–70 ms at the median, compared with 2–15 ms
on heap. Keep heap as the reference. Investigate the CPU work that
remains on repeat before changing storage layout or caching policy.

## Paired observations

Each cell shows median (minimum–maximum) milliseconds over three
observations. The first two time columns measure client submission
through complete response collection. Compute repeat minus first
inside each pair before summarizing. CPU covers the PostgreSQL cgroup
during each statement and excludes the client and loopback origin.

| Visible | Query | Storage | First ms | Repeat ms | Client change ms | CPU change ms |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| 1% | Payload | Heap | 3.118 (2.962–3.205) | 2.056 (2.025–2.061) | -1.093 (-1.148 to -0.902) | -1.036 (-1.157 to -0.971) |
| 1% | Payload | Managed | 99.867 (99.790–112.468) | 56.875 (53.851–60.035) | -45.939 (-52.433 to -42.992) | -44.153 (-51.932 to -42.751) |
| 1% | Count | Heap | 3.208 (2.926–3.507) | 2.049 (1.918–2.073) | -1.290 (-1.434 to -0.877) | -1.361 (-1.427 to -0.965) |
| 1% | Count | Managed | 102.142 (98.629–119.509) | 55.492 (53.526–56.854) | -45.288 (-65.983 to -43.137) | -44.780 (-65.096 to -42.009) |
| 90% | Payload | Heap | 18.850 (16.708–20.291) | 15.155 (14.972–19.794) | -1.736 (-5.136 to 0.944) | -1.645 (-5.102 to -1.221) |
| 90% | Payload | Managed | 115.512 (108.419–135.346) | 69.732 (65.669–88.488) | -45.780 (-46.858 to -42.750) | -44.888 (-52.118 to -41.383) |
| 90% | Count | Heap | 3.822 (3.785–3.906) | 2.518 (2.376–2.624) | -1.304 (-1.530 to -1.161) | -1.354 (-1.477 to -1.191) |
| 90% | Count | Managed | 102.085 (100.832–102.342) | 57.895 (53.993–58.958) | -43.127 (-48.349 to -42.937) | -42.630 (-47.609 to -42.079) |

All 48 timed statements matched the expected results including
duplicates. The narrow and broad policies exposed 101 and 9,090 rows.
Every managed statement made 12 requests and received 62,963 body
bytes including 59,348 Parquet bytes. The heap contacted no origin.
The fixed order cannot isolate initialization, caching or other
effects. Three pairs cannot establish tail latency or capacity.

The separate untimed control observed access denied without origin
requests after revocation. Following regrant with the narrower policy,
both queries saw the smaller result on that same connection. These
checks cover this synthetic fixture only.

## Why both policies transfer the same bytes

The [fixture](../../../../../src/test/lakehouse/fixtures/managed-projection-check.py)
writes one unpartitioned file without manifest column bounds for this
case. The 10,000 published IDs cycle from 0 to 99. Both policies
intersect the single row group. It has no column or offset indexes.
PyArrow 27.0.0 and a separate local range trace on an earlier fork
build give the following breakdown. The timed run collected byte
totals only.

| File region | Bytes received |
| --- | ---: |
| Leading magic | 0 |
| id | 1,219 |
| pad | 54 |
| extra | 57,658 |
| Footer and trailer | 417 |
| Total | 59,348 |

Eight Parquet range GETs covered offsets 4 through 59,351 inclusive.
The count also fetched the payload column. The
[protected path](../../03c-managed-rls.md#decision-and-alternatives)
leaves policy evaluation in PostgreSQL. The bound custom scan declines
security qualifiers. The ordinary table scan supplies no predicate
and requests all columns. The staged overlay also requires a complete
slot map and prevents the v2 pruning descriptor. An unfiltered metadata
count would include rows hidden by policy.

For an untimed diagnostic, sort the published table by ascending id
before writing, keep `store_schema=False` and add `row_group_size=1000`
and `write_page_index=True` to the writer. Keep the overlay and both
queries unchanged. On the earlier local build, group statistics left
one candidate for the narrow policy and nine for the broad policy.
Both queries still fetched all ten groups at both selectivities
(32 Parquet GETs, 58,786 bytes each). Recheck this diagnostic on the
target build before treating it as a regression baseline.

Compare published-only and mixed cuts next. Measure the count separately
from the payload query. Any future column selection must preserve all
inputs needed by PostgreSQL, including policy and recheck columns, and
prove equivalent results and failure behavior. Do not export policy
expressions to the reader.

## Reproduction

Build [the reviewed revision](https://github.com/anvai-labs/pgdatalake/commit/ce8a3d108d9ca71480f5964dbe18dd1c54253836)
with the settings and tool versions in the receipt. On a reserved
Linux host run the command in the receipt without `--measure` first,
verify the scope and background activity, then run the full command
once. Each arm uses a new restricted connection for two autocommit
statements. One warm-up pair precedes three alternating pairs per
policy and query. The loopback origin serves one file.
PostgreSQL adds one local staged overlay. Use the same quota of four CPUs, 2 GiB
memory limit and zero swap. The combined cluster peak through the
last measured query was 63.05 MiB including setup. The final authorization
control ran after this observation. Background services remained
active. The invocation spanned about ten seconds at whole-second
resolution. Cost remains withheld without pricing and billing inputs.
