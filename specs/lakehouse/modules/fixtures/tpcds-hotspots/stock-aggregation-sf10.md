# SF10 grouped aggregation after the serial experiment

[Observations and Rust replay](stock-aggregation-sf10.zip) ·
[Offline checks](../../../../../scripts/perf/test_grouped_cte.py) ·
[Earlier full demand](stock-cte-demand-sf10.md) ·
[Shadow decision](../../../19-query-shape-taxonomy-and-cost-model.md#shadow-aggregation-decision)

**Keep the serving defaults.** On 26 December 2026 we verified the opening
SF10 pins, captured plans for three SQL files and compared ten returns for
ordinal 78. A worker then lost storage access. The catalog and object
endpoints became unreachable before the closing pin check. This is a
partial local runtime receipt. The replay below is an offline sensitivity
test. No timing qualifies a promotion or regression claim.

## Two restrictions on the same dimension

A separate [plan comparison](stock-aggregation-year-plans.json) after
recovery matched all five input identities and 137 column names and types
at both boundaries. This does not close the earlier runtime series.
We ran six EXPLAINs without ANALYZE. These are estimates only. The
modified SQL variants have no execution, result or cost qualification.

The [PostgreSQL pivot](../../../../../src/backend/access/lakehouse/cte_pivot.c)
adds an OR of the live discriminator values to each branch. It deduplicates
the generated terms among themselves. When a leaf already carries the
same years as an IN list, the scan displays both the original scalar
array test and the generated OR, joined by AND.

| SQL file ordinal | Original leaf IN | Date scan rows with OR alone / both | Top groups with OR alone / both |
|---|---|---:|---:|
| 4 | No | 428 / 4 | 47,491 / 457 |
| 11 | No | 428 / 4 | 33,301 / 321 |
| 78 | Yes | 428 / 4 | 33,301 / 321 |

Date scan estimates are per parallel participant. The top aggregate is
above the gathers. For 78, removing the redundant input restriction in
a diagnostic copy raised the group estimate by about 104×. Adding it
to 4 and 11 moved the estimates in the opposite direction. Even 33,301
is about 13.65× below the earlier full count for 78. The effect is
consistent with counting selectivity twice. It explains only part of the
error and says nothing about elapsed time.

To reproduce, use the same analyzed instance and settings as the
plan-only probes below. Keep LIMIT 100 and discourage sort. Compare
the two forms of each SQL file in one read-only session. Immediately
after every date key equality, include or omit the leaf clause
`and d_year in (Y,Y+1)` with Y equal to 1999 for 4 and 78, 1998 for 11.
The offline check regenerates both SQL hashes from the original files.
The boundary hashes cover the opening identity map serialized as sorted,
compact JSON. No new ANALYZE or benchmark samples enter this comparison.

## Can the planner estimate the hash state?

Use only the top grouped producer of the materialized CTE. The ordinary
plan can stop this producer early. With LIMIT 100 on ordinal 78 it
emitted just 9,893 groups in a separate profile. The independent variable
for the second scenario is the **earlier full-demand count** from the
same five pinned inputs on a different build. The two controlled profiles
on 78 also emitted 454,585 groups apiece.

| SQL file ordinal | Current planned groups | Earlier full groups | Full / planned | Planned state MiB | Historical state MiB |
|---|---:|---:|---:|---:|---:|
| 4 | 47,491 | 487,204 | 10.26× | 23.19–46.38 | 237.89–475.79 |
| 11 | 33,301 | 454,096 | 13.64× | 16.26–32.52 | 221.73–443.45 |
| 78 | 321 | 454,585 | 1,416.15× | 0.16–0.31 | 221.97–443.93 |

The [06f assessment](../../06f-portable-planning.md#grouped-aggregation-shadow-assessment)
used hypothetical **512 and 1,024 bytes per group** and zero separate
fixed overhead. These inputs test sensitivity. They are uncalibrated.
For example, the profiled 78 hash producer reported a single batch
and a peak of 98,337 KiB (about 96 MiB). The two historical scenarios
overstate that observed peak, while the plan-based ones miss it by
orders of magnitude. A matched count alone cannot size the state.

- For a single instance at 256 MiB work_mem both sources fit the
  hypothetical 512 MiB budget. At 32 MiB work_mem the planned groups
  still fit 64 MiB on all three files. The historical counts exceed both
  the instance and shared limits at 32 MiB on all three. Under full demand this changes the experiment
  priority from trying hash to abstaining.
- With two simultaneous top producers sharing a hypothetical 64 MiB
  remainder, the 1,024-byte plan scenario for 4 and 11 exceeds the shared
  limit alone. On 78 even that plan scenario reports a fit. These are
  **simulations**. We measured neither concurrency nor 32 MiB execution.
  The producer is above the gathers. Its instance count is independent of
  the number of workers below it.
- The scenarios assume equivalent grouping alternatives for a hash
  consumer that discards order. The LIMIT flag conservatively allows early
  stop, so these limited scenarios abstain. The full-demand scenario uses
  the same group count and state assumptions. Do not use this replay to
  rank the ordinary merge path, issue a grant or size the entire query.

## Partial runtime observations for ordinal 78

These are provisional client seconds through fetch. Each complete
three-attempt cell reports its median and range. The others list
individual valid returns. Counts are logical storage operations per
valid return. Every such return matched the archived native PG19 type
OIDs, multiplicities and fetch order. Full demand returned 4,451 rows.

| Demand | Path | Valid / attempted | Seconds | Whole + range GETs | Body bytes |
|---|---|---:|---:|---:|---:|
| LIMIT 100 | Ordinary pivot | 2 / 3 | 5.380, 5.406 | 15 + 117 | 118,790 |
| LIMIT 100 | Sorted grouping, hash joins | 3 / 3 | 12.516 (11.776–13.213) | 15 + 118 | 118,791 |
| LIMIT 100 | Hashed grouping, hash joins | 3 / 3 | 4.770 (4.755–4.890) | 15 + 117 | 118,790 |
| Full | Ordinary pivot | 1 / 1 | 8.850 | 15 + 117 | 118,790 |
| Full | Sorted grouping, hash joins | 1 / 1 | 11.735 | 15 + 117 | 118,790 |
| Full | Hashed grouping, hash joins | 0 / 1 | I/O error | Unknown | Unknown |

The initial ordinary LIMIT fetch lost its result metadata when the
counter query reused the cursor. The resulting type comparison failed.
An untimed repeat verified the result before reading counters. Keep the
original slot invalid. The full hash attempt failed with SQLSTATE
`58030`. Neither failed slot has recoverable timing or request counts.
No attempt replaced either one. Other builds were active on the host.
All ten valid returns used warm reader state. Each recorded 170,476,328
bytes delivered from memory and one response byte per range GET on
average. Logical HEAD and stream counts were zero. The cache delivery
meter recorded 102 successful validation probes for the 117-range
samples and 103 for the 118-range samples. Do not add these probes to
the origin totals. These counters do not classify the other 15 ranges
or establish savings from skipping validation.

Separate LIMIT profiles show why the controlled pair matters.

| Path | Producer groups | Root temp blocks written | Store sales worker rows | Inferred leader share |
|---|---:|---:|---|---:|
| Ordinary pivot | 9,893 | 76,629 | 9,545,886 and 9,742,766 | 33.0% |
| Sorted grouping, hash joins | 454,585 | 76,628 | 10,364,260 and 10,259,258 | 28.4% |
| Hashed grouping, hash joins | 454,585 | 0 | 12,731,127 and 12,888,494 | 11.0% |

Both gathers in each profile launched two workers. Subtract the two
worker counts from the 28,800,991 store rows to estimate leader share.
The scan reported 9,600,330.33 rows per loop across three loops. The
exact pinned COUNT matched the input receipt. PostgreSQL's single-precision
reltuples estimate rounded it to 28,800,992. The controlled plans preserve
join order, hash conditions and gather placement relative to the scans.
Grouping, sorting and Merge Append versus Append change together. The
ordinary pivot also changes consumer joins and uses Gather Merge. Root
temp blocks are inclusive, 8 KiB each. No per-node peak is a query peak.

## Scope and reproduction

1. Use stock PG19.0 with C collation and a release PGXS build of 0.1-fdw at
   `243fd05b098ce8311236f5f3783cd023907682ab`. PostgreSQL executable SHA-256
   `0ec92db2190dbab32c585f42ecdc1c0333d4aff6263d98765a1c0bfcb55e174a`,
   extension SHA-256
   `57ccf0838fd41771b1ed252aa8126f6388117827fd11a426bafb47551668a6fc`.
   On a private instance preload the module. Attach the five Lakekeeper
   inputs and ANALYZE once as in the [prior procedure](stock-cte-demand-sf10.md).
   Check the 137 names and types, UUIDs, schema and snapshot schema IDs,
   metadata location hashes and resolved snapshots against the
   [independent input receipt](../stock-native-inputs-sf10.json).
2. Use a fresh read-only connection per execution. Set dynamic statistics,
   CTE pivot on, CTE predicate pushdown and JIT off, work_mem 256 MiB,
   hash_mem_multiplier 2, and two workers per gather. Ordinary pivot
   keeps native method preferences. Both controls disable merge joins and
   Gather Merge. The sorted control disables hash aggregation. The hashed
   control discourages sort. In table order rotate the first arm each
   round. Prepare each query without parameters. Time EXECUTE through
   fetch, then check the cached plan with EXPLAIN VERBOSE. Use a 120 s
   statement timeout. For full demand remove just the final LIMIT line.
   The [original files](../../../../../scripts/perf/tpcds/queries99)
   order by all output columns. Profile separately with EXPLAIN ANALYZE,
   VERBOSE, BUFFERS and node timing off.
3. In the disposable database only, bind the exported
   `pg_lakehouse_server_origin_stats` using the
   [fork's seven-field type](../../../../../src/backend/access/lakehouse/lakehouse--0.1.sql)
   in a private schema. This SQL binding is absent from the stock package.
   Difference server-wide storage and cache delivery counters around
   EXECUTE and fetch. Exclude PREPARE and EXPLAIN. Physical HTTP attempts,
   LIST, REST calls and billed bytes are unknown. Launch intervals, priced
   compute shape, region, storage and network charges are missing. Withhold
   monetary and provider cost claims.
4. The archive contains selected plan fields, opening pins, attempt records
   and the Rust replay. For each SQL file and demand the plan-only probe
   discouraged sort at 256 MiB, leaving merge and Gather Merge enabled.
   The scenarios reuse those top estimates at both hypothetical budgets.
   Input fields are ordinal, LIMIT flag, estimated and earlier full groups,
   work_mem MiB and instance count. Output fields are ordinal, LIMIT flag,
   memory, instances, source, groups, bytes per group, instance bytes,
   total bytes, pressure and trial priority. Each budget equals twice
   work_mem. The replay never reads current outcomes.

From the repository root, extract the archive into a fresh temporary
directory and check the replay with the pinned Rust toolchain.

```sh
out=$(mktemp -d)
unzip -q specs/lakehouse/modules/fixtures/tpcds-hotspots/stock-aggregation-sf10.zip -d "$out"
python3 -B scripts/perf/test_grouped_cte.py
cd src/backend/access/lakehouse/core
rustc --edition=2021 --crate-type lib --crate-name anvai_io_plan anvai-io-plan/src/lib.rs -O -o "$out/libanvai_io_plan.rlib"
rustc --edition=2021 "$out/evaluate.rs" -O --extern anvai_io_plan="$out/libanvai_io_plan.rlib" -o "$out/evaluate"
"$out/evaluate" < "$out/scenarios.txt" | diff -u "$out/shadow.csv" -
```
