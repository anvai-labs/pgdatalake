# Managed inner-join projection qualification

PostgreSQL can request a narrow certified cut for an independent input of
a read-only inner join. The plan carries the attributes required by the
query. At execution the TableAM and reader verify the actual cut and retain
any other fields needed for safe conversion. The join, its predicates and
multiplicities remain PostgreSQL's responsibility.
[Admission rules](../../03-managed-visibility.md#column-projection-on-a-certified-cut) · [Full plans, pins and reader events](managed-join-qualification.zip)

## Identical joined SQL

The [preceding experiment](pinned-plan-controls.md#managed-join-projection)
compared single-table and joined statements on one build. Here each row
compares the **same joined statement** before and after the planner change.
The local bucket table has one match for every signed remainder, including
the NULL bucket. Both builds match the pinned FDW reference in row count,
type OIDs and typed result digest. The single-table managed and FDW controls
kept identical per-table request counts and response bytes across builds.
Each fact ran once with the same file opens and row groups, zero groups
pruned and zero HEADs. The new plans applied two physical columns. Their
request totals now match the two-column single-table controls.

| Scale and fact | Groups | GETs before → after | Response MB before → after | Seconds before → after |
| --- | ---: | ---: | ---: | ---: |
| SF1 store_sales | 8 | 788 → 35 | 115.35 → 8.47 | 3.332 → 0.484 |
| SF1 catalog_sales | 6 | 994 → 28 | 97.75 → 3.94 | 2.601 → 0.267 |
| SF10 store_sales | 73 | 7,543 → 300 | 1,176.94 → 109.19 | 37.534 → 4.501 |
| SF10 catalog_sales | 55 | 9,454 → 181 | 993.18 → 50.68 | 28.643 → 2.321 |

Each cell contains one execution per build, in baseline-first order. MB
uses decimal units. Timings include instrumented execution and temporary
result capture on the local rig. They qualify the observed runs only.

A separate native fixture checks duplicate keys on a self-join and a mixed
managed/FDW join. Plain EXPLAIN issued zero requests to its fixture origin.
After another session committed an overlay, a prepared mixed join returned
the new duplicates and reported zero applied columns for its managed scan.
Generic join parameters, a volatile join condition and a full outer join
exercised fallback. [SQL smoke](../../../../../src/test/lakehouse/fixtures/managed-projection-check.py)

## Original managed SF10 q15

Both builds returned the archived 100-row typed result for the repository's
`query15.sql`. Both plans recorded 472 file opens, examined 472 row groups and pruned
zero. Ten of the 16 sequential scans changed to custom scans. Six sales
scans applied two or three columns and four item scans applied 18. The
eight existing projected date scans kept their widths. Two branches
with semi joins retained full-width scans of store sales, item and date.
The join types, tree topology outside the scan substitution, and actual
rows and loops at each corresponding node agreed across both runs.

| Build | Seconds | GETs | Response GB | Root temp blocks written |
| --- | ---: | ---: | ---: | ---: |
| Baseline | 292.582 | 58,282 | 7.646 | 157,126 |
| Candidate | 113.079 | 16,631 | 2.687 | 146,543 |

The signed trace measured 71.5% fewer GETs and 64.9% fewer response bytes.
There was one elapsed observation on each build. Store sales accounted for
15,618 of the remaining 16,631 GETs across four aliases, two projected and
two full-width. The proxy totals are per table. Qualifying the two semi-join
branches requires alias-level evidence and duplicate/NULL correctness tests. The results above give
no estimate for the effects of widening the guard to semi joins.

## Sampled scoped FDW worker counts

The FDW comparison reused one ANALYZE collection on the five pinned tables.
Nine fresh backends ran the original q15 in three cyclic orders of the
per-Gather worker limit. All returned the same typed 100-row result.
At limits one and two, each of six Gather nodes launched the permitted
number of workers. These counts are per node and do not give simultaneous
statement-wide worker counts. All nine roots wrote 2,519 temp blocks.

| Workers per Gather | Median seconds (min–max) | Median GETs (min–max) | Median response MB | Median unique Parquet MB | Median repeated Parquet MB |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 26.596 (26.310–27.737) | 962 (962–962) | 302.95 | 302.30 | 0.42 |
| 1 | 15.126 (14.802–15.475) | 1,926 (1,919–1,982) | 586.87 | 300.63 | 286.01 |
| 2 | 10.542 (10.450–10.765) | 2,165 (2,158–2,165) | 635.06 | 300.63 | 334.21 |

Unique bytes are the union of returned Parquet offsets **within each object**,
summed over the statement. Repeated bytes are the remaining Parquet response
bytes. They include repeated demand across aliases. Total response MB also
includes metadata. All signed traces recorded zero HEADs and zero one-byte
Parquet GETs. They cannot identify validation embedded in larger reads or
attribute overlap to a particular worker. For store sales, all three widths
recorded 176.34 MB of distinct offsets across 73 objects. Median
repeated store-sales bytes rose from 0.34 MB to 283.53 MB and 331.02 MB.
Catalog sales touched 53 objects at width zero and 52 at the other widths.

On this sample the two-worker plan saved 16.05 s at the medians and cost
1,203 additional GETs per correct result compared with serial execution.
Use those as separate inputs to an elapsed-time objective and a request
budget. Before changing planner costs, trace which scan alias and participant
requests each extent and compare an alternative that coordinates overlapping
reads under the same authorization, memory and in-flight limits. The
leader's parallel reader event covers only its backend. The proxy covers
all participants. No worker setting changes with the managed projection.

## Replay and scope

Use a preloaded disposable release cluster, the local SF1/SF10 fixtures
and the module hash of the installed server for each arm. The baseline
source was `34d7388936b2d679fb9c805ca4e509d8ba2a9809`. Its loaded module
was `26526bc8557e637f211a4f83befdd2a0ba4c85f0c9dd4cc48a8eac794cc291a3`.
The planner change in this commit produced module
`21c45dd51e256fc9ca678f5ad15b125faf4629bbd78913813b8858e1034bb021`.
SeaweedFS image ID was
`sha256:4b42c212543a0acd4c0e675215ecdcaf62a186ef98def76c7e12701871222d15`
and Lakekeeper was
`sha256:ecb24b8390cc42700ecc0068a424ac27ead626ab821c3a885860efa297ce9991`.
The signed proxy counts completed origin responses during each measured SQL
statement across all participants. Setup, preliminary EXPLAINs, background
traffic outside the proxy and REST catalog calls are outside that window.
The measurements have no billed cloud launch, regional rates or network
charges from which to compute dollar savings.

Run the first three commands on each build, and the worker control on the
candidate. The scale and worker fixtures check the server's loaded module,
UUIDs and pins before collecting measurements.

```sh
controls=src/test/lakehouse/fixtures/pinned-plan-controls.py
original=src/test/lakehouse/fixtures/sf10-q15-plan.py
python3 "$controls" --experiment projection --scale sf1 --module-sha256 "$module_sha" --output "$arm-sf1.json"
python3 "$controls" --experiment projection --scale sf10 --module-sha256 "$module_sha" --output "$arm-sf10.json"
python3 "$original" --face managed --module-sha256 "$module_sha" --output "$arm-q15.json"
python3 "$controls" --experiment workers --scale sf10 --pairs 3 --module-sha256 "$module_sha" --output workers.json
```
