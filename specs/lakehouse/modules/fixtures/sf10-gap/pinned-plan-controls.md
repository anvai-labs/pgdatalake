# Managed projection and scoped planner statistics controls

These local experiments isolate two findings from [the pinned q15 run](q15-current.md).
They exercise a release build of `de304f0cf9ddc65981979fccd50a60583925a897`,
including the managed executor change in #447. The replay and all three
[receipts](pinned-plan-controls.zip) belong to one experiment.
[Replay fixture](../../../../../src/test/lakehouse/fixtures/pinned-plan-controls.py)

## Managed join projection

The single-table query counts rows and sums the item key and quantity. The
inner join adds a local heap containing one row for each possible signed
remainder modulo 16. Each fact, including a NULL key, matches exactly once.
Both queries return one aggregate row. Its PostgreSQL type OIDs and typed
multiset digest matched the pinned scoped FDW aggregate in all four cases.
Both managed variants run in one PostgreSQL backend with parallel query
disabled. They use the same authorized cut and budgeted windows, with
identical file opens and row groups and zero pruned groups. Each fact scan executes once. This isolates an access-path difference
from join selectivity and remote rescans.

| Scale and fact | Row groups | Single GETs | Join GETs | Single response MB | Join response MB |
| --- | ---: | ---: | ---: | ---: | ---: |
| SF1 store_sales | 8 | 35 | 788 | 8.47 | 115.35 |
| SF1 catalog_sales | 6 | 28 | 994 | 3.94 | 97.75 |
| SF10 store_sales | 73 | 300 | 7,543 | 109.19 | 1,176.94 |
| SF10 catalog_sales | 55 | 181 | 9,454 | 50.68 | 993.18 |

MB uses decimal units. Counts include metadata GETs. Every arm observed
zero HEADs. The single-table managed custom scan applied both requested
columns. Its entire request fingerprint matched the narrow FDW reference.
Adding the join selected an ordinary managed sequential scan. The bound-cut
planner clears the projection candidate for this multi-relation query block
without a pruning hint. The current cut uses 23 fields on store_sales and
34 on catalog_sales. [Planner gate](../../../../../src/backend/access/lakehouse/managed_scan.c) · [Certified-cut contract](../../03-managed-visibility.md#column-projection-on-a-certified-cut)

**Proposed serving change.** Qualify the existing projection path for a
read-only, unparameterized inner join. Have PostgreSQL provide all columns
needed for outputs, joins and executor rechecks. Leave cut validation, field
binding, conversion checks, deletes and overlay fallback with their current
owners. First compare the *same joined SQL* before and after the change,
including mixed attachments, prepared-plan fallback and a held-out join.
The single-table numbers above establish an opportunity. They do not measure
a candidate implementation or predict a whole-q15 saving.

## Scoped FDW statistics

Two sets of foreign tables shared the same servers, table UUIDs, snapshot
selectors, column descriptors and reader mapping. The maintenance owner had
a separate mapping with the same scoped fixture credentials. Only the second
set received explicit ANALYZE, with the default 64 MiB data sampling target
per relation. Its five relations had statistics on 141 columns altogether.
The fresh set had zero column statistics and unknown `reltuples` on all five.
The budget selects whole files. It is a sampling target rather than a cap on
transferred bytes. [FDW sampling](../../../../../src/backend/access/lakehouse/fdw_analyze.c)

For each query, the order of three pairs was fresh/sampled, sampled/fresh,
fresh/sampled. Each execution used a new backend with the same reader role,
dynamic statistics, budgeted windows, 4 MiB work memory and at most two
workers per Gather. All six q15 runs matched the archived 100-row typed
digest. All six held-out q35 runs matched its archived one-row digest.
The three repeats reuse one collected sample. They measure execution
variability under that sample. Sampling variability needs separate collections.

| SF10 query and stats | Median seconds (range) | Median GETs (range) | Median response MB | Median root temp blocks written |
| --- | ---: | ---: | ---: | ---: |
| q15 fresh | 125.583 (122.597–126.086) | 972 (972–972) | 305.23 | 3,429,538 |
| q15 sampled | 10.906 (10.785–11.122) | 2,166 (2,164–2,175) | 633.57 | 2,519 |
| q35 fresh | 7.021 (7.010–7.086) | 270 (270–270) | 95.02 | 206,145 |
| q35 sampled | 0.538 (0.532–0.575) | 237 (237–237) | 64.82 | 1,252 |

On q15, the four store_sales scans each estimated 1,000 rows when fresh and
returned 28,800,991. After collection, PostgreSQL recorded approximately
28.8 million rows. Six Gather nodes each launched two workers. The four
parallel-aware store_sales scans projected the same columns as their serial
counterparts and continued to report zero Iceberg rescans. Yet store_sales
alone rose from 459 GETs and 176.73 MB to 1,473–1,494 GETs and
505.76–511.54 MB. The proxy covers all participants. The reader event on a
parallel plan covers only backend executor intervals in the leader.

**Maintenance payback.** The five ANALYZE statements took 4.545 s in total,
with 1,812 GETs, zero HEADs and 181,298,070 response bytes. Charging all five
tables to either workload, one subsequent execution recovers that elapsed
time at either observed median. For q35 alone, collecting statistics recovers
its GET count after 55 executions and its transferred bytes after seven. For
q15 alone each execution costs another 1,194 GETs and about 328.34 MB at the
medians, so it cannot amortize those two collection costs. For a mixture, the
estimated GET break-even is 33 times the q35 execution count at least equal
to 1,812 plus 1,194 times the q15 execution count. This tally applies while
the sampled pins and workload remain comparable.

**Planner decision.** The existing scoped statistics path improved latency
and spill on both original SQL statements. Its storage tradeoff depends on
the plan. Keep explicit maintenance and compare zero, one and two permitted
workers on analyzed q15 with identical pins and projections. Attribute
overlapping ranges and validation requests to each table before proposing a
cost-model change. This experiment varied the statistics available to the
planner and did not isolate worker count from join selection.

## Replay and measurement scope

Build the fork in release mode and preload lakehouse in a disposable cluster.
Use the SF Lakekeeper/S3 fixtures, libpq settings for the cluster and its
`psql` on PATH. Pass the SHA-256 of the installed module. The fixture checks
the module mapped by the running server and checks UUIDs and snapshot IDs
against the committed per-scale censuses. Each command creates its own
database and roles and drops them on exit.

```sh
fixture=src/test/lakehouse/fixtures/pinned-plan-controls.py
python3 "$fixture" --experiment projection --scale sf1 --module-sha256 "$module_sha" --output projection-sf1.json
python3 "$fixture" --experiment projection --scale sf10 --module-sha256 "$module_sha" --output projection-sf10.json
python3 "$fixture" --experiment statistics --scale sf10 --pairs 3 --module-sha256 "$module_sha" --output statistics-sf10.json
```

The PostgreSQL 20devel module SHA-256 was
`796646e898b90c5959c4b7133a524b85552219a48f2219bbbd1157c04ab3dbec`.
SeaweedFS and Lakekeeper had the same image IDs as the preceding
[measurement](q15-current.md#measurement). The signed proxy records completed
object responses during each instrumented statement, excluding setup,
preliminary plan comparisons and REST catalog traffic. The local comparison
has no billed instance, cloud launch interval, applicable regional rate card
or measured network charge. Report requests and bytes directly. Elapsed
observations include planning, execution and temporary heap result capture.
