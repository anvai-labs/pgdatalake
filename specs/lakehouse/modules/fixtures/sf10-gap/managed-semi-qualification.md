# Managed semi-join projection and planner switch

A pulled-up positive semi join can project independent managed inputs.
PostgreSQL owns membership, NULL semantics and scalar InitPlan evaluation.
The cut reader receives the needed fields. Each execution still qualifies
its own binding, descriptor and overlay. `lakehouse.rowgroup_pruning` is
a user-settable boolean with a compiled default of on. Set it before planning
when comparing access paths. Prepared paths retain their existing execution
checks. [Planner and executor contract](../../03-managed-visibility.md#column-projection-on-a-certified-cut) · [Consumer mapping](../../06f-portable-planning.md#join-projection-across-lake-io-consumers)

## Original q15

Each cell compares the unchanged query file on the same five authorized
pins for that scale. The two store-sales inputs in the year branches went
from full-width sequential scans to four-column custom scans. The other
two store-sales inputs retained their two- and three-column projections.
Plan node topology outside the scan substitutions, join types, relation
aliases and actual node rows and loops matched between baseline and
candidate. The candidate returned the same 100 rows and PostgreSQL type
OIDs at each scale. SF1 also matched a separately measured scoped FDW
result on the same pins. SF10 matched the archived typed digest.
[Plans and signed I/O receipts](managed-semi-qualification.zip)

| Scale | Baseline GETs → candidate | Response MB before → after | Seconds before → after | Row groups examined per arm |
| --- | ---: | ---: | ---: | ---: |
| SF1 | 1,037 → 274 | 142.91 → 28.69 | 11.176 → 5.725 | 66 |
| SF10 | 16,631 → 1,125 | 2,687.06 → 314.80 | 110.022 → 46.118 | 472 |

Zero row groups were pruned. The managed plans ran without parallel
workers. Each query's backend storage-attempt event reconciled with the
signed proxy GET and HEAD counts, including in the explicit-off runs. SF10 store sales alone fell from 15,618 to
459 GETs. The candidate's fresh backends reported `on` with source
`default`. The baseline used the same effective setting from the default at
SF1 and an explicit session SET at SF10. Measurements are one execution per
arm in baseline-first order. MB uses decimal units. Charge elapsed time,
requests and response bytes separately. These local runs have no cloud
launch interval, billed regional rate or transfer charge.

## GUC controls

Two non-filtering inner joins exercise the shipped switch separately.
A fresh connection used the compiled default for each default arm. A
different backend set the GUC off before planning. The queries, pins,
typed results and group coverage matched. The default applied two columns
on each fact and matched the narrow FDW control. Off selected a full-width
sequential scan. One execution per cell.

| Scale and fact | Default / off GETs | Default / off response MB | Default / off seconds |
| --- | ---: | ---: | ---: |
| SF1 store_sales | 35 / 788 | 8.47 / 115.35 | 0.469 / 3.229 |
| SF1 catalog_sales | 28 / 994 | 3.94 / 97.75 | 0.262 / 2.754 |
| SF10 store_sales | 300 / 7,543 | 109.19 / 1,176.94 | 4.304 / 31.045 |
| SF10 catalog_sales | 181 / 9,454 | 50.68 / 993.18 | 2.252 / 26.743 |

On the candidate the same unmodified q15 also ran with the default and
with an explicit OFF. The latter disables the family's projection and
pruning paths at planning. Use the before/after table above for the
incremental semi-join effect. Both modes returned the same typed result.

| Original q15 | Default / off GETs | Default / off response MB | Default / off seconds |
| --- | ---: | ---: | ---: |
| SF1 | 274 / 2,418 | 28.69 / 260.89 | 5.725 / 19.832 |
| SF10 | 1,125 / 58,522 | 314.80 / 7,649.44 | 46.118 / 261.307 |

## Attributing the four store-sales scans

The signed proxy sees object paths. To observe each scan separately, a
diagnostic replay enrolled four managed relations with identical field
descriptors, grants for the same role, and the same table UUID and Iceberg
pin. Each binding used its own signed listener. The fixture substitutes
those relations in the four FROM clauses and preserves the original SQL
aliases. It checks result types and multiplicity, operator tree, join
conditions, output expressions, actual rows and loops. It records the
original and diagnostic SQL hashes and compares the signed per-table
request fingerprints, including ranges and response bytes.

For the baseline, the year branches each used 7,543 GETs and 1,176.94 MB.
Cross-items used 300 GETs and the average branch used 304. This sums to
15,690 store-sales GETs. The unmodified query used 15,618. Separate
bindings added 72 GETs and 4.31 MB, including 68 additional Parquet GETs.
All four other tables retained identical signed request fingerprints in the
baseline replay. On the candidate, the two isolated year branches each
applied four columns and used 452 GETs and 176.39 MB. The other two
isolated sales branches used 300 and 304 GETs. The candidate diagnostic
totalled 2,422 GETs across all tables versus 1,125 on the original SQL.
All five table fingerprints changed in this replay. The measured difference
precludes assigning these alias counts to the unmodified query. The replay
does not isolate the cause of the fingerprint change.
Use the diagnostic to identify costly scan shapes. Use the unmodified SQL
above to quantify the serving improvement.

## Reproduce

Build `lakehouse-dev` at `fdc35863de16c000daf271397019f38cdb9fc0bc` and the candidate as release
builds. Use a disposable preloaded cluster and the Lakekeeper and
SeaweedFS scale fixtures. The observed Lakekeeper image ID was
`sha256:ecb24b8390cc42700ecc0068a424ac27ead626ab821c3a885860efa297ce9991`.
The SeaweedFS image ID was
`sha256:4b42c212543a0acd4c0e675215ecdcaf62a186ef98def76c7e12701871222d15`.
Stop the server before installing a different
module. The fixtures verify the loaded module hash and pinned table UUIDs
and snapshot IDs. The module SHAs for this build location were
`bedfc57d54d9afa902db3f014b9eaceabc6c7f862872466d8c35097ecf79f8b3` and
`8a7153bcbf81a5b94ab23d44ac1416af3a94d3b3127e8ab93d1f181d263d69da`.
Signed request totals cover the instrumented statement. Pin setup, REST
catalog calls and SF1 FDW reference execution have separate measurement
windows. The SQL qualification is specific to the PostgreSQL managed face.
The separate installed Python smoke used PyArrow 26.0.1, native module
`2cc47f9049688374094f867c5fec221285069f4c77cab78f9777a93bded4a3fa`
and the published [reader vector](../embedded-reader-v1.json) with SHA-256
`6e922603bdfd9f3a759daab3d0fd4d89d2895734c9da763004dcefbd02b15fac`.
Its one-column and two-column scans agreed after the host semi join.

The opt-in ProximaDB adapter at `f528e178821bb31494c25a9299115f0d68a98efc`
independently resolved `pgdatalake-core` at its own pin
`4e6670fd3c309055f2ca7a65459eef3411e717e5` with the standalone feature
profile. Running its fixture from the adapter directory with
`python3 tests/fixture.py` passed 16 tests on each of two snapshot
generations and one count test on an all-deleted generation. These include
projected Arrow reads with Iceberg deletes and duplicate values. The
adapter run measured correctness only. It did not run q15.
[Adapter fixture and dependency verification](https://github.com/anvai-labs/proximaDB/blob/f528e178821bb31494c25a9299115f0d68a98efc/integrations/anvai-reader/tests/fixture.py)

```sh
fixture=src/test/lakehouse/fixtures
python3 "$fixture/sf10-q15-plan.py" --face managed --scale sf10 --pruning default --module-sha256 "$module_sha" --output q15.json
python3 "$fixture/q15-scan-attribution.py" --control q15.json --module-sha256 "$module_sha" --output q15-aliased.json
python3 "$fixture/pinned-plan-controls.py" --experiment pruning-default --scale sf1 --module-sha256 "$module_sha" --output switch-sf1.json
```

Repeat the original query with `--scale sf1` and repeat the switch control
with `--scale sf10`. Use `--pruning off` on the candidate to reproduce the
full-query GUC comparison. The [native smoke](../../../../../src/test/lakehouse/fixtures/managed-projection-check.py)
covers NULLs on both sides, duplicate matches, scalar InitPlans, generic
parameters, anti joins, correlated subplans and overlay fallback.
