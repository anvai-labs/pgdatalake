# Join cardinality and the latency and request targets

For the SF1/SF10 planner trials, geometry-to-path mapping and the PostgreSQL, managed and embedded implementation sequence, see [Planning tiled Iceberg joins](08e-iceberg-join-tiles.md).

## Historical LAN rankings and qualification

The r4 same-shape LAN cohort at `38188a1718e` identifies candidates for
the first optimization wave. The cohort has q1 through q35 excluding q14 and q15.
Each completed query ran once. The latency top 20 account for 1,011.23 of
1,149.51 seconds, 28,089 of 31,368 HEAD and GET requests, and 795.28 of
924.12 MB of object body data. The separate request top 20 account for
29,175 requests and share 18 queries with the latency top 20.
[LAN ranks and run identities](fixtures/tpcds-join-cardinality/lan-sweep.json)

These ranks describe the historical executions. For example, q22 ranked
eighth in latency and eighteenth in requests. Its short digest is consistent
with an empty result. Native PostgreSQL independently returned zero on a
later Lakekeeper SF1 snapshot set and 100 on the separate signed SF1
fixture. Qualify each historical comparison against native PostgreSQL on
its own pins and original SQL before using it for a release decision or a
training label. Keep q22 in the historical counts and omit its savings from
the qualified set until that check succeeds. [Result qualification](08c-tpcds-hotspots.md#returned-values-and-performance-qualification)

Freeze the cohort and rankings before A/B. Report first-row and completion
latency, HEAD and GET by kind, object bytes, and provider charges under an
explicit tariff. Paired runs must preserve the typed result, including
multiplicity. Report canceled attempts and their observed spend separately.
A default meant to improve both outcomes qualifies when it reduces cohort
latency and request cost together within the byte and memory budgets.
Individual regressions need an explicit decision and a retained conservative
variant. For a latency-only candidate, keep the request and byte impact
visible and evaluate it as a separate policy choice. Use alternating repetitions
and run the wide suite after qualifying the pinned controls.
[Signed SF1/SF10 read-window diagnostic](02e-read-window-policy.md#signed-lan-diagnostic-on-sf1-and-sf10)

The measured overlap puts q4, q18, q24, q25 and q28 in the first latency and
request cohort. q31 leads the byte ranking. q9 leads latency and ranks 16th
for requests. Keep an I/O budget on both while testing projection and range
delivery. The tuned q35 control sits outside the current latency top 20 and
remains a regression check. q85 remains on the broader timeout watchlist.

The first replay splits by the observed bottleneck. Use q18 and q28 for
join cardinality and repeated fact access. Use q4, q24 and q25 for CTE build
and consumer work. The archived q24 and q25 plans already use hash joins
and contain no regular SubPlans. q13 and q7 rank second and third for
requests on the LAN cohort, so use them as request-cost checks. A prior
q7 join-method perturbation left request counts flat. Check coverage and
range geometry before attributing savings to a join change.
[Archived planner decisions](08c-tpcds-hotspots.md#what-both-explain-plans-show)

The r3 and r4 logs agree on all 33 result digests, HEADs, GETs and bytes.
Reported wall time totals differ by 0.07%. q35 used 263 GETs, including
248 ranges, in both and elapsed time fell from 46.1 to 9.96 seconds. The
single-sample timing supports a follow-up with matched instrumentation
before attributing the change to lower decode work. The current LAN rig
reports `lakehouse.join_key_pruning=off` from its default and
`lakehouse.read_window_growth=auto` from the client. Its plain EXPLAIN shows
an existing grouped `agg_pullup` join for q33 and q85. Disabling
`lakehouse.agg_pullup` restores one regular SubPlan per query. Measure the
remaining CTE build and consumer work before extending the matcher.
[Handoff](https://github.com/anvai-labs/pgdatalake/pull/139) ·
[GUC and plan observations](fixtures/tpcds-join-cardinality/lan-sweep.json)

## Composite overlap on pinned SF1

The offline probe verifies the pinned Parquet hashes and counts on the same
inputs as the signed replay. All key components use strict integer equality.
It groups each filtered input by the full key. Each shared key contributes
the product of the duplicate counts on both sides. NULL key components
contribute no pairs. The independence control multiplies the measured
marginal match fractions over the same complete-key population. This isolates
correlation from filtered input size. It is a diagnostic, separate from
PostgreSQL's own selectivity formula.
[Probe](../../../scripts/perf/composite_join_probe.py) ·
[Edge definitions](fixtures/tpcds-join-cardinality/edges.json) ·
[Outputs](fixtures/tpcds-join-cardinality/overlap.json)

| Filtered edge | Exact pairs | Independent marginal estimate |
|---|---:|---:|
| q28 returns to catalog sales, customer and item | 28 | 26.71 |
| q28 with both sides date-filtered, customer and item | 7 | 4.11 |
| q28 store sales to returns, customer, item and ticket | 1,904 | < 0.01 |
| q18 store sales to returns, customer, item and ticket | 5,832 | < 0.01 |
| q54 store sales to returns, customer, item and ticket | 2,016 | < 0.01 |
| q68 catalog sales to returns, item and order | 144,067 | 102.51 |

A coordinated hash sample is useful when the full keys overlap at enough
distinct values and the weights are dispersed. With a 1/16 sample and eight
seeds, the three store-sales/returns edges each cleared the trial floor of
32 shared keys. The filter-qualified customer/item edges never cleared that
floor. At 1/64, only four of eight seeds passed for the q28 ticket edge.
A sparse sample can support a broad overlap estimate while providing too
little evidence for the rare edge that drives the join tree. The floor is
an experiment parameter. The kernel needs a bound on estimator uncertainty
as well as sample size before a planner can trust it.

## Ordinary planner with diagnostic cardinalities

The replay kept the SQL, input pins, authorization, reader and ordinary
PostgreSQL join settings fixed. A benchmark-only module used the existing
`joinrel_setup_hook` to substitute completed cardinality measurements
before path enumeration. The date arm substitutes counts only for fact and
date edges. The composite arm substitutes counts for connected join subsets
containing a measured composite edge, including the higher joins around
that edge. This is an upper-bound experiment on cardinality information.
The separate hash control discourages nested loops with ordinary estimates.
[Plan and execution receipts](fixtures/tpcds-join-cardinality/plan-selection.json)

Run columns show median seconds and a common request count for
completed arms. Timeouts show the cap and observed request range.
Labels follow the archive and query filenames. q68 used
the oracle arm, which supplies counts for every provided connected
subset. No separate composite-only sample was recorded for q68.

| File | Ordinary | Diagnostic arm | Diagnostic |
|---|---|---|---|
| q28 | 40 cap / 36,863–37,803 | `composite_truth` | 4.37 / 3,691 |
| q18 | 18.33 / 19,329 | `composite_truth` | 3.63 / 3,306 |
| q54 | 30 cap / 24,916–25,451 | `composite_truth` | 2.18 / 2,143 |
| q68 | 17.92 / 7,763 | `oracle` | 17.52 / 14,897 |

q28 matched the archived completed PostgreSQL run. q18 returned the
same empty result. q54 matched the completing hash control.
Run the offline check for SQL identity, pair coverage, completed
result agreement within each file and the table arithmetic.

```sh
python3 -B -m unittest discover -s scripts/perf -p test_join_plan_archive.py
```

q28's date-only runs also timed out. Its composite-count arm still chose
four nested loops and reached the same request count as the completing hash
control. Which input repeats matters more than the number of nested loops.
The q68 ordinary and diagnostic arms agreed with each other. The independent
native SF1 reference reached its 25-second cap, leaving result qualification
open. The measured q68 I/O also illustrates the cost of selecting on latency alone. The
q68 arm corrects the catalog-sales/returns join inside the CTE and increases
requests by 92% with the same result. Its separate hash control used 7,415
requests. Treat the two-pair timings as diagnostic and the one-pair q68
timing as exploratory. The controls do not qualify a LAN speedup.

To reproduce the overlap measurement, run `scripts/perf/composite_join_probe.py`
with the archived hotspot fixture directory and this module's `edges.json`.
The fixture includes `pins.json` and the materialized Parquet inputs.
For the plan control, compile [the diagnostic module](../../../scripts/perf/composite_join_plan_probe.c)
with the target server's PGXS and load the resulting library in the
replay session. For each unchanged SQL statement, set `cardprobe.rows` to a
semicolon-separated list of sorted comma-separated alias sets and their
row counts from `joinrel_actual_counts` in the receipt. Leave the setting
empty for the ordinary arm. The probe is for exact-fixture experiments in
an isolated cluster.

## Scan evidence and PostgreSQL consumers

Use the [06l input](06l-scan-controls.md#scan-evidence) for gate 3.
PostgreSQL retains join recognition, legality, CTE statistics and
rescan costing. Keep a materialized consumer separate from its scan.
The [Q4 control](fixtures/q4-consumers.md) is a case outside the
gate 4 families. It cannot substitute for q28 and q18 against q54 and
q68, combined latency and request evidence, shaped SF10 or managed
cuts. Report missing arms. Keep defaults unchanged.

## SF10 file 28 preflight

**2026-12-28 UTC · Closed at preflight.** Does PostgreSQL need the three
date estimates as well as the filtered overlap to avoid repeated
remote reads? The owner authorized one diagnostic on file 28
(TPC-DS template 25). Require native, overlap alone and all four
under a common cap. Stop on missing evidence. No new shared run.

**Inputs.** The six table UUIDs, snapshots, file counts and row
counts in the [08e archive][plans28] matched the saved
[planning inventory][inv28]. Check the inventory and receipt hashes
there. Match the trimmed SQL hash for file 28 in that receipt, the
[overlap receipt][q28-data] and the four-count smoke in the archive.
The sensitivity plans rely on the archive and ordinal for identity.

We reconstructed the four values on these historical pins without
using the target join's execution counts as inputs.

- Use the [saved projections](#sf10-q28-filtered-overlap). Verify the
  inventory and each Arrow file's digest, field IDs and row count.
  The private vector manifest has SHA-256
  `305a115ec93f5deb561b71ac029b713097463269f4903020478774e311a9f908`.
- For d1, take just April 1999 from the date projection. Match the
  date and store sales pins, fields and zero deletes in
  [date coverage][dates28]. In its `receipt.json` check that
  `facts.store_sales.counts.rows` has unique keys and sums to
  28800991 including NULL. Sum the frequencies of the 30 April
  keys for 259750 store sales. The archive supplies frequencies.
  The private projection supplies the April keys.
- For d2 and d3, use all 214 dates in April through October 1999.
  Count 261255 returns and 1498004 catalog sales before dropping
  incomplete pairs. Sum matching return frequencies over complete
  catalog customer and item keys for 12 pairs.

These reproduce the four smoke inputs. The historical planner
experiment itself used execution labels. The reconstruction needs
private data and supplies no acquisition cost or current binding.

**Plans and executions.** In `sf10/planner/28-*.json`, apply the
[08e exposure definition][flip] to the two sales scans and d3.
An exposed scan need not reopen a file.

| Plan | Nested loops | Exposed among these three |
| --- | ---: | --- |
| `ordinary` | 4 | store sales |
| `four_way_only` | 4 | d3 |
| `observed_four_edges` | 3 | none |

With overlap alone, Materialize has an estimate of 11 rows from
returns, catalog sales and d2. The winning plan joins store sales
and d1 before d3. It never builds the four-way subset by itself.
With all four estimates the plan materializes the 12-row overlap.

In `sf10/executions.jsonl` ordinary timed out at 75 seconds.
The overlap-only arm has no execution in this archive. The
four-count run in `sf10/smoke-q28.json` completed under a 240-second
cap and opened the d3 file once. The completed hash control cannot
replace the missing arms. No comparison of actual reopens follows.

The later inventory used dynamic statistics with the guard on
and no ANALYZE. Its cold and warm plans for file 28 match and
have seven hash joins and no nested loop. They are planning records.
The separate [pilot][pilot28] reports eight scan loops and 139 opens
in total. Neither establishes a benefit from supplying these counts.
The need for the three extra estimates remains unresolved. No change
to costing, collection, defaults or release gates.

[plans28]: fixtures/tpcds-join-cardinality/scale-plan-replay.zip
[inv28]: fixtures/sf10-shapes.md#planning-inventory-for-offline-join-work
[dates28]: fixtures/sf10-gap/date-coverage.zip
[pilot28]: fixtures/sf10-projection.json

## Filtered PostgreSQL shadow

**2026-12-28 UTC.** Test one filtered two-input shape using the
gate 2 observer. Require matching integer equality filters on the
third projected columns and strict equalities on the first two.
Bound each refresh at 32768 live rows. Admit no partial coverage.
Require agreement with SQL or a documented refusal, unchanged plans
and results, and no added origin requests during planning.

**Scope.** Use the [gate 2](#gate-2-shadow) transaction, user,
binding and query checks. The [refresh order][counts] supplies
two integer keys followed by one integer selector on each side.
Validate three distinct physical fields. Retain complete triples
only, charging rows with NULLs against the live limit. A missing
side, a changed binding or a mixture of projection widths cannot
produce a filtered count. Discard the state at transaction end.

The adapter matches each selector to one non-NULL integer
constant in the planner restrictions. During join setup it lends
the two arrays to Rust. The first slot supplies the Bloom filter.
The same [verifier](#filtered-key-replay) checks the candidate
keys against the first input again. Excess candidates cause
refusal. Refresh order can affect admission. The two arrays
reserve 1572864 bytes of row payload at 24 bytes per triple.
Planning also needs the 512 KiB filter and up to 10000 candidate
entries. These limits exclude allocator and map overhead. The
count is at most 2^30 and fits exactly in the diagnostic float8.

**Closed on local runtime evidence.** The [fixture][probe] uses
two bindings of pin 502 after a position delete. Join on block
ID and on `sparse` equal to `changing`. Require `rare = 0` and
`at_limit = 0`. With `rare = 1` instead, the match disappears.
The observer reported five pairs in either join order and zero
for the empty case. SQL agreed on stock PostgreSQL 19 and the
fork. The fixture compares EXPLAIN JSON and request counts.
It checks both the live limit and excess candidate groups.

In a separate untimed stock 19.0 check on that fixture, compare
observation off and on in separate transactions. Use serial
scans, recorded statistics, file HEAD requests enabled, join-key
pruning off and JIT off. Count fixture HTTP requests and response
body bytes around each statement, including catalog and metadata.
Each refresh read two data files and one position-delete file.

| Statement | Requests | Body bytes |
| --- | ---: | ---: |
| Refresh block ID, sparse, rare | 49 | 152381 |
| Refresh block ID, changing, at_limit | 58 | 457747 |
| Plain EXPLAIN per case | 0 | 0 |
| Direct or reversed query, each | 57 | 198072 |
| Empty query | 60 | 198357 |

PostgreSQL estimated three rows in each case. Plans, results and
request and byte totals matched across settings. A fresh pair of
refreshes cost 107 requests against 57 for one direct execution.
This counts full refresh work in both arms. It leaves CPU time,
reuse economics and multiway SF10 qualification open. No planner
row estimate changes.

## Filtered key replay

**2026-12-28 UTC · Untimed local runtime evidence.** Can a
compact candidate set recover the [file 28 overlap][sparse-filter]
that changed PostgreSQL scan exposure in [08e][flip]? Keep its
three date counts fixed. Only the overlap is under test. Close
on agreement with the earlier SQL count or on refusal. A wrong
count fails. The Rust tests also distinguish 12 from 48 pairs
with identical single-column frequencies. Run in the core workspace.

```sh
cargo test --locked --release -p pgdatalake-core --lib join_estimate
```

Use the saved, verified projections from the earlier comparison.
Check the same pins, inventories, vector digests, fields and row
totals. Select both inputs by membership in the same 214 dates.
Pass one ordered customer and item key per selected row, using
`None` for either NULL component. The caller certifies coverage
and scope. The helper checks lengths against the filtered totals.

1. Insert the complete returns keys into a 512 KiB Bloom filter.
   Hash the two signed little-endian 64-bit fields in order with
   SHA-256. Take the first four little-endian 32-bit words modulo
   the bit count, numbering from the low bit within each byte.
2. Scan the filtered sales once. Count full keys passing all four
   bit checks. Decline above 10000 distinct keys.
3. Revisit the same filtered returns. Sum the candidate frequencies
   for exact matches using the existing strict equality calculation.
   Every match passed the filter. False positives can force refusal
   but cannot add pairs. Never count a NULL key.

The local adapter verified the saved Arrow projections and supplied
261255 returns and 1498004 catalog rows to the Rust helper. It kept
3237 distinct catalog keys and gave exact bounds **[12, 12]**, in
agreement with the earlier independent SQL count. The additional
pass visits 261255 return slots, including 256566 complete keys.
No new object reads were measured.

The logical summary uses 524288 filter bytes plus 24 per candidate
(two integers and a frequency), or **601976 bytes** here. The
[date-first replay][prior-filter] kept 256566 return frequencies
at 24 bytes each. These figures exclude the date domain, file
accounting, map overhead, validity and input storage. This replay
materialized both filtered inputs. The summary bound gives no
bound on total memory or evidence of a latency or I/O saving.

Only the synthetic controls run in CI. Replaying the SF10 count
requires the private vectors. The observer cannot accept
these filtered subjoins or their full group counts. No planner
integration, plan execution or change to the qualification gates.

[sparse-filter]: #sf10-q28-filtered-overlap
[prior-filter]: #bounded-acquisition-and-refresh

## Parquet metadata qualification

[21b](21b-parquet-metadata.md#evidence-and-rollout) contributes physical
observations to gate 3 through [06l](06l-scan-controls.md#parquet-reuse-observations).
Start with PostgreSQL shadow checks under gate 2. Repeating a footer
cannot establish join cardinality, supply missing coverage or authorize
a planner read. Require the existing result and cost gates before using
new observations to influence a plan.

## Implementation gates

**2026-12-27 · Owner decision.** The [06f assessment](06f-portable-planning.md#filtered-references-to-a-grouped-producer)
uses only the projected producer group count from that analysis. The
later diagnostics did not change the hash-versus-sort choice. The
[grouped track](06o-grouped-controls.md) closed at #724. Gate 1 closed after
the [last offline comparison](#sf10-q28-filtered-overlap). The frozen
grouped fixtures
remain available for replay.

Serving integration, grouped key mapping, runtime evidence collection,
live acquisition, and CPU and memory qualification stay frozen until
the owner names them. With no second consumer identified, the
[placement decision][place] is PostgreSQL replay support (#729).
The gates below describe dependencies. Closure qualifies only the
bounded offline checks.

1. For stats generation, compare compact key-frequency summaries with bounded
   exact summaries on filtered inputs. Measure sample bytes, refresh work,
   uncertainty and query-frequency amortization. Evaluate sparse overlap and
   duplicate-heavy keys explicitly. Preserve authoritative snapshot and
   field-ID identity on every summary. Condition on verified predicate
   coverage before trusting a filtered estimate.
2. Pass estimates and uncertainty into PostgreSQL's existing joinrel setup
   seam only when relation identities, operators, snapshot, parameter
   bindings and the authorization context agree. Start with strict inner
   equality. Base statistics and ordinary costing handle unsupported or
   unknown shapes. Use the same estimate for a join relation independently
   of which decomposition discovered it. Validate supported parameterized
   paths explicitly before using their estimates. Reload and invalidate
   summaries off the planning hot path. Perform zero remote statistics
   fetches in the planner.
3. In the shared Anvai Lake kernel, keep a portable statistics representation
   containing field IDs, scope, coverage and uncertainty. The PostgreSQL
   adapter maps eligible predicates and keeps exact execution and visibility.
   Python and ProximaDB can supply equivalent scoped observations. Start
   with evidence that can also be collected without a PostgreSQL executor.
4. Run q28 and q18 against q54 and q68 as held-out cases. Keep cases outside
   those families in the replay. Require the combined latency and request
   gate on the LAN cohort, then shaped SF10 and managed-cut cases before
   changing defaults. Price data-file opens, read volumes and repeat access
   on the chosen plan. Calibrate the cost of probe work independently of any
   cardinality correction. Compare bounded range concurrency on identical
   row-group coverage to isolate its latency benefit and verify request cost.

### Managed append control

**2026-12-28 UTC.** The [bounded shadow][managed-refresh] uses
the managed ancestry fixture in the core. Run from the Rust workspace
with host integration enabled:

```sh
cargo test --locked --release -p pgdatalake-core --lib managed_visibility
```

The test `refresh_checks_the_statement_cut_before_comparing_work`
replays two integer fields over statement cuts. The `refresh_cases`
tests check the horizon, peak memory, exact ties, uncertainty and
conflicting resource preferences. These controls qualify no
planner change. Keep the deployment gates below.

**2026-12-28 UTC · Delivery order.** The same library test calls
the replay helper on a second transition. The visible
input lists new segments out of order. The shadow decision must
remove one and load three in increasing ID order. One, two and
three scoped workers summarize the loads. For each width replay all
six permutations of those three results. Each of the 18 maps must
match the independent ten-row recount, including duplicate keys.
Refuse an incomplete delivery, a repeated result in place of a
missing one, a late duplicate and a result for the departed ID.
This is an untimed fixture with synthetic seals and work profiles.

[managed-refresh]: 06o-portable-advice.md#managed-refresh-shadow

### Gate 2 shadow

**2026-12-27 · Owner decision and stop rule.** #735 tested the
scalar path. The [SF10 q28 control][flip] showed why the second
case matters. Changing the filtered overlap from 12 to 48 exposed
catalog sales again. A date estimate alone did not shield store
sales. The local comparison below tests whether the host can
observe joint counts. It cannot establish a plan improvement.

Use the [distinct fixture][probe] with two bindings to snapshot
502. Join `edges` and `calendar_keys` on equal `block_id` and
equal `constant_per_key` to `changing`. Compare both orientations
with actual SQL rows. Require the same EXPLAIN JSON and request
total as the same refreshes with observation off. Check exact
zero for a NULL component. Require silence on incomplete inputs,
unsupported predicates, an exceeded budget or a changed pin.

Close this observation after those controls or a recorded refusal
with its reason. Wrong counts, changed plans or extra requests
fail the check. No follow-on work starts automatically. The
filtered multiway q28 query remains outside this test.

**Exit recorded.** On the local stock 19 fixture the direct and
reversed queries returned the same count of 131072 pairs in shadow
as the SQL count. Each block supplies four copies per parity on
each side after position deletes. The all-NULL component yielded
zero. Plans matched with observation off and on. The fixture
compares combined refresh and EXPLAIN request totals. The
refusal controls passed. Close this restart here. No timing or
benefit on a multiway plan follows.

**Composite control.** With shadow on and sizing off, explicit
two-column refreshes provide two independent transaction-local
summaries. Use two different foreign relation IDs. A replacement
drops that relation's summary before binding. A third distinct
input drops both. No scan capture or session retention of these
summaries. Respect the scalar input and role checks. Match two
strict built-in integer equalities in either clause order, pairing
fields by position. The two-column case declines base filters.
The [count diagnostic][format] validates each frequency table and
uses the same multiplicity calculation as the scalar path.
The hook declines rounded results at or above 2^53. A changed
pin, missing side or excess group count produces no report.
See [refresh instructions][counts] for both modes.

[format]: 08f-shadow-estimates.md

**Scalar control.** Observe the existing complete
integer count estimator at PostgreSQL join setup. Use the normal
build. Keep the [sizing experiment][counts] and its defaults.
Set `lakehouse.join_count_mode = shadow` explicitly in the session.
The default is `off`. Only `estimate` applies counts. A scalar shadow
can reuse a complete sizing pair or collect its own pair from two
eligible scans with `join_count_capture` enabled. The latter pair
expires at transaction end. Once a shadow side is installed, decline
until both shadow sides match. Never substitute a retained side or
feed a shadow scan into sizing. Explicit two- and three-column
refreshes in shadow still populate only the composite slots.

- One Rust calculation supplies strict equality pairs with
  multiplicity. The PostgreSQL adapter recognizes eligible
  relations, operators and filter constants. Both modes share
  the binding, role, physical field and invalidation checks.
  Only the pre-existing sizing path writes join rows or marks
  the plan role-dependent for these counts.
- On eligible plans DEBUG1 reports host rows and equal pair
  bounds, including exact zero. Decline a rounded result at or
  above 2^53 because the float8 boundary can lose integer precision.
  Missing evidence, unsupported clauses and bound parameters
  yield no observation. There is no lookup on a cache hit that
  bypasses planning.
- Reuse the planner capability in 06n. The fork and stock 19
  have it. Stock 17 and 18 omit these settings. Today's collector
  requires pinned foreign tables. Managed reads need an adapter
  certifying their visible rows, including any private overlay.
  A published pin alone does not establish managed visibility.
- This first case covers two base inputs and one equality filter.
  The filtered overlap from gate 1, changed-file summaries,
  parameterized paths and multiway joins remain outside it.
  No change to join selection, telemetry capture or defaults.

**Local runtime evidence.** On stock PostgreSQL 19.0 the
[distinct fixture][probe] uses a recorded statistics policy and
two pinned tables with position deletes. The direct and reversed
joins each returned 388574 pairs. PostgreSQL estimated 166 on
this run. The shadow reported 388574 for both and zero for the
empty filter. Host estimates can vary. Plans matched with and
without observation. The fixture compares the combined request
count with refresh alone. A separate local check in a single
connection observed 186 refresh requests and zero fixture calls
during each EXPLAIN. These are untimed checks on synthetic data.
No latency or cost claim follows. Launch and resource intervals,
complete network accounting and tariffs are unavailable.

[counts]: ../08-maintenance.md#43-join-counts
[probe]: ../../../src/test/lakehouse/fixtures/fdw-distinct-check.py

### Membership observation

**2026-12-30 UTC · Gate 2 extension.** For two filtered three-column
refreshes, allow a pulled-up semi or anti join with the preserved and
inner inputs each equal to a single base relation. Check the full join
relation set including the anti join's own identifier. Keep both strict
key comparisons and both selectors mandatory. Reorient by the preserved
input before [exact verification](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/shadow/overlap.rs).
Report the distinct intersection and matching left rows. Duplicate
right keys contribute to inner multiplicity only. Subtract matching
left rows from all selected left rows for anti membership. Keep
selectors of NULL keys at the unused end of the same bounded array.
NULL selectors never match. Candidate exhaustion still causes refusal.

On the [fixture][probe], 16,384 rows pass the left selector. Two
distinct pairs match five left rows. `EXISTS` returns 5 and
`NOT EXISTS` returns 16,379 including NULL keys. Check both refresh
orders, unchanged plan JSON and equal request counts. The explicit
refresh itself reads data. No planner reads are added. This does
not estimate a multiway or correlated inequality query.

The separate `reader_shadow` setting also compares existing eligible
grouped membership producers at the host's costing call. For each
spool over `work_mem`, charge one sequential read of its estimated
pages per additional reference. Use the core tuple size convention
and `seq_page_cost`. Record the hypothetical ranking at DEBUG1.
[The fixture](../../../src/test/lakehouse/fixtures/grouped-membership-check.py)
checks a positive surcharge at 64 KiB and zero at 128 MiB. This is a
sensitivity test. Actual spill, partial reads and latency are unmeasured.
The original cost comparison remains authoritative.

### Gate 1 exit

**2026-12-27 · Owner decision fulfilled.** Close gate 1 after
one bounded offline SF10 q28 customer and item comparison.
Keep two conclusions separate.

- **Date edges.** [#727](#catalog-sales-date-keys-at-sf10) established
  accuracy for two catalog-sales date joins on one SF10 layout.
  The date-only controls in [08e][flip] still exposed store
  sales under a repeatable inner branch. The sampled estimates alone
  have no demonstrated benefit for that decision.
- **Sparse overlap.** The [SF1 probe](#composite-overlap-on-pinned-sf1)
  counted seven filtered q28 pairs. The [SF1 plan controls][controls]
  supplied counts for multiple subsets. The SF10 controls in 08e
  isolated sensitivity to overlap with the three date counts fixed.
  At 3 or 12 pairs q28 exposed neither sales fact. At 48 it exposed
  catalog sales. For q18 the corresponding change was from 4 to 17.
  These were diagnostic inputs. The offline check below recovered
  the q28 count independently. The shorter ordinary timeouts prove
  no latency advantage.

Compare a bounded exact frequency summary of each date-filtered
input against an independent pair count on the same verified pins.
Join store returns to catalog sales on the complete customer and
item key. Exclude NULL components and multiply duplicate counts.
Fix input and summary limits before replay. Never feed observed
pair counts into the estimator. The #727 vectors lack these keys.
New data access requires separate authorization.

Report uncertainty with every estimate. A complete exact result
has equal bounds. If coverage or budget fails, abstain. If plausible
counts span different observed exposure outcomes, leave the plan
decision unresolved. The tested counts do not locate the switch
point. The comparison ends this work even on refusal.

The later [bounded replay](#bounded-acquisition-and-refresh)
covers modeled acquisition and one same-pin refresh only.
Independent layouts and reuse across queries remain unqualified.
Gate 1 exit did not start gate 2. The later owner decision
permits only the [shadow check](#gate-2-shadow).

[flip]: 08e-iceberg-join-tiles.md#what-the-sf1-and-sf10-events-establish
[controls]: #ordinary-planner-with-diagnostic-cardinalities
[place]: 06f-portable-planning.md#grouped-aggregation-shadow-assessment

### First offline comparison

The [offline probe](../../../scripts/perf/join_strata.py) takes
already filtered, replayable integer key vectors, one per probe file,
and one complete build vector. The caller must verify both inputs
including authorization, file coverage, predicates, types and NULL
semantics. Match both table, snapshot, field and predicate identities.
Keep ordering and seed with the fixture. Reject a combined row count
over the caller's limit.

For strict inner equality, count occurrences of each non-NULL build
key. Sample probe positions uniformly without replacement within
each file up to the per-file cap. Scale sampled matches, including
build multiplicity, by that file's row count divided by its sample
size. Sum across nonempty files. Observed matches give a lower bound.
Add unseen rows times the largest build frequency for an upper
bound. These are deterministic bounds. If the sample misses but the
upper bound is positive, decline. Compute exact pairs separately.

The clustered test puts twenty misses and eighty hits in separate
files. Two sampled keys per file and a duplicated matching build
key give 160 estimated and exact pairs. The first four rows miss all
matches. This control tests weighting only. The helper validates
all keys and reads them for truth. Sample counts imply no physical
read savings. No PostgreSQL planner consumes this result.

### Catalog-sales date keys at SF10

**2026-12-27 · Untimed local runtime evidence.** Revisit the two
SF10 catalog-sales abstentions in [08f][catalog-prior]. Compare two
sampling methods with 28160 fact positions each. Can covering
every file recover the two filtered date joins? The [record][catalog]
stores estimated rows in seed order, rounded to three decimals.
A null estimate means abstention. Error is the larger ratio of
estimate to exact or its inverse, for estimates that exist.

| File | Exact pairs | Host | Prefix misses | Median error¹ | Max error¹ |
| --- | ---: | ---: | ---: | ---: | ---: |
| 18 | 1594247 | 53552 | 14/16 | 1.005 | 1.020 |
| 28 | 1498004 | 41586 | 12/16 | 1.011 | 1.044 |

¹ Stratified, 16 estimates each. The host rows are from node 12 of
the [analyzed pilot][catalog-pilot].
Results cover two known edges on one layout. The 16 seeds measure
sensitivity to sampling. These are untimed replays.

Use the SF10 manifest pins and predicates from the [archive][catalog-old].
Keep the caller's authorization and verify current UUIDs, snapshots,
schema and field IDs, file counts, ordered inventories and row totals
before and after extraction. Require no deletes. Match the earlier
private inventory digests over path, row count and size tuples sorted
by path. Read each Parquet file in row order, checking field IDs and
row counts. Keep paths and raw vectors private.

- Probe field 1 is the unfiltered catalog-sales sold date key. Retain
  all 14401261 positions, including 71973 NULLs.
- Build field 1 is the date key. For 18 select quarters 2001Q1 through
  2001Q3 by field 16. For 28 select months 4 through 10 in 1999 by
  fields 9 and 7. The complete domains had 274 and 214 distinct keys
  respectively, no duplicates or NULLs. The exact counts agreed with
  independent Arrow membership counts and the archived join labels.

Call [compare_layouts][catalog-code] with the ordered probe vectors,
each filtered build vector, verified column identities and a combined
row limit of 15000000. Run seeds 0 through 15 in CPython 3.12.16.
For each seed use a fresh Random instance to sample 512 positions
per file. Start a separate Random at the same seed to shuffle the file
order. Take the same total positions from the start of that sequence.
Scale prefix matches by total rows divided by positions taken.
Apply the same bounds and refusal rule. This clustering control does
not reconstruct an earlier ANALYZE sample.

Each prefix fits in one file. Just 14 of 55 files had any match for
18 and 25 for 28. Inspecting the first 28160 positions in each file
found hits in only 8 and 11 files respectively. File coverage matters
even with millions of qualifying pairs. A point estimate remains
uncertain. The deterministic bounds leave 14373101 positions unseen.

**Acquisition.** The owner confirmed a nonexclusive slot on the LAN
rig and storage machine from 19:33 to 19:53 UTC. Released at 19:35:11
UTC. PostgreSQL, Docker, Trino, a runner listener and agents were
present on the rig. Garage and Lakekeeper served the fixture.

The single extraction read 110 ranges and 3890692 response bytes
for the fact key and 5 ranges and 284476 bytes for the date fields.
These include footer reads and exclude metadata discovery, catalog
traffic and local replay. The same vectors served both joins, all
seeds and the exact check. At eight bytes per probe key the sample
has 225280 value bytes before validity or indexing. This is a logical
budget. The extraction read the full projected columns. There is no
measured reduction in acquisition work or claim about timing or money.
Launch intervals, resources, tariffs, complete HTTP attempts, network
and storage charges are unavailable.

[catalog]: fixtures/sf10-catalog-sample.json
[catalog-old]: fixtures/shadow-integer-join.json
[catalog-prior]: 08f-shadow-estimates.md#results-and-promotion-gate
[catalog-pilot]: fixtures/sf10-projection.json
[catalog-code]: ../../../scripts/perf/join_strata.py

### SF10 q28 filtered overlap

**2026-12-27 · Untimed local runtime evidence.** The final
[comparison][q28-code] gave **12 pairs, bounds [12, 12]**. A
separate SQL join over the same raw projected rows counted 12.
All 12 shared keys matched once. The [aggregate receipt][q28-data]
covers one intermediate join on known pins. Store sales, tickets
and final result cardinality are outside its scope.

| Input | Date matches | Complete keys (rows) | Distinct keys |
| --- | ---: | ---: | ---: |
| Store returns | 261255 | 256566 | 256566 |
| Catalog sales | 1498004 | 1494228 | 1494206 |

The two exact summaries retained 1750772 entries for 1750794
complete rows. They eliminated only 22 repeats. This demonstrates
accuracy with full coverage. It leaves compact estimation, refresh
and reuse unqualified. The result agrees with the earlier count in
the [08e controls][flip]. Those controls changed scan exposure
between 12 and 48 with date counts fixed. This replay neither
locates a threshold nor measures any plan or latency change.

#### Replay and limits

Use the verified SF10 inventory and extraction checks described
[above](#catalog-sales-date-keys-at-sf10). Require authorization,
unchanged pins, complete files, matching field IDs, signed 64-bit
keys and no deletes. Verify inventory before and after extraction.
Keep projected vectors private. Reject incomplete coverage. Check
vector checksums, row counts and field IDs again on local replay.

Supply physical row counts and these streams to `compare` in order.

- Date fields 1, 7 and 9 give key, year and month.
- Returns fields 1, 4 and 3 give returned date, customer and item.
- Catalog fields 1, 4 and 16 give sold date, bill customer and item.

Apply months 4 through 10 inclusive in 1999 to both inputs.
The selected domain has 214 unique non-NULL dates. Count complete
customer and item keys per side, dropping any NULL component.
Sum the products of matching frequencies. Independently, SQLite
joins the raw triples on date and both key columns, preserving
duplicates. Only the [tests][q28-tests] compare against the stored
executor label at node 11 of the archived SF10 hash control.

Fix limits before replay. Allow 18000000 input rows including dates,
2000000 distinct entries summed across both summaries and 1000000
reference pairs. Stop the SQL count at one above its limit to detect
overflow. Abstain on any breach. These are logical limits. The local
replay staged all 17349742 rows in memory.

The owner reserved the query rig and storage server for non-quiet
extraction on 2026-12-27 from 20:01 to 20:21 UTC. Early release was
at 20:05:04 UTC. PostgreSQL, Docker, Trino, a runner listener and
agents were present on the rig. Garage and Lakekeeper served the
fixture. The full projections took 248 range responses including
footers and 81011251 body bytes. This excludes catalog traffic and
inventory discovery. No timing or cost claim follows. Launch times,
resource shapes, complete request attempts, network and storage
charges and rates are unavailable.

[q28-data]: fixtures/sf10-q28-overlap.json
[q28-code]: ../../../scripts/perf/q28_overlap.py
[q28-tests]: ../../../scripts/perf/test_q28_overlap.py

### Bounded acquisition and refresh

**2026-12-27 · Owner-authorized offline replay, complete.** Can
the [same edge](#sf10-q28-filtered-overlap) retain exact bounds
within 8 MiB of logical state and reduce projected body bytes?
Stop after one date-first replay and one missing contribution on
the same verified pins. Keep the 18 million input row and one
million pair limits. Abstain on incomplete coverage, incompatible
traces, inconsistent refresh or budget failure.

| Acquisition | Ranges | Body bytes | Logical payload |
| --- | ---: | ---: | ---: |
| Full projections (#730) | 248 | 81011251 | 42020240 |
| Date first, modeled | 188 | 51911955 | 6159736 |
| One file refresh, modeled | 4 | 1117501 | reuse date-first state |

**Both replay counts were 12, with bounds [12, 12].** The
[receipt][acq] links the two source records by digest. The
date-first model removes 60 ranges and 35.9% of body bytes.
The byte reduction depends on file layout. If every file has
a qualifying date, the model removes no ranges.

#### How to reproduce the comparison

Use the private ordered vectors and range traces of #727 and
#730. Before replay verify authorization, UUIDs, snapshot IDs,
schema, field IDs, inventory hashes, vector hashes, file order,
counts, signed 64-bit types and absence of deletes as above.
Match every catalog date vector including NULLs and row order.
Across all 55 single-row-group files the footer and date ranges
from #727 matched the first two ranges from #730 exactly.
Verification itself read the full local inputs. No new remote
work or timed execution was performed.

Call [acquire][acq-code] with the date and returns triples above
and physical row counts including each catalog file's size in rows.
Keep the 28 recorded ranges for dates and returns. Build exact
return frequencies by complete customer and item key on the
selected dates. For each catalog file supply both range sequences
(offset, length), a date loader and an aligned customer and item
loader. Only 25 files had any selected date. Charge their two
extra key ranges once, assuming the footer and dates stay available.
Each eligible sale contributes the return frequency for its key.
Retain one pair count per file, including known zeros.

Charge eight bytes per date key in both models and 24 per distinct
composite key including its frequency. For 214 dates, #730 needs
1750772 such entries under this accounting. The alternative keeps
256566 entries and 55 eight-byte counts. The budget excludes
scope, indexing, working memory and serialization overhead. Neither
payload is a resident memory measurement.

Invalidate the contribution with the most modeled body bytes
(first in inventory order for ties). Reload only that file's
projections, replace its count and require the total to agree.
This tests recovery on unchanged inputs. Any scope change requires
fresh evidence. That replay held snapshots fixed. A
[separate fixture](#changed-sales-snapshots) changes sales files.

#### Decision

Keep date-first acquisition as a candidate for selective layouts.
Do not introduce a summary cache on this evidence. For repeated
identical requests an authorized final count takes eight value
bytes plus its scope. With one acquisition and N such uses,
modeled body bytes per use are 51911955 / N. A complete already
required pass could supply those inputs without a separate read
only if coverage and authorization match. No scan or ANALYZE
integration was exercised. A future restart would need to show
whether a verified file delta justifies retaining the larger state.

[Tests][acq-test] cover refusal, multiplicity, skipped key loads
and the aggregate checks. The model excludes metadata discovery,
retries and cache effects. No latency, resource or money claim
follows. Launch intervals, resource shapes, full request attempts,
rates, network and storage charges are unavailable.

[acq]: fixtures/sf10-q28-acquisition.json
[acq-code]: ../../../scripts/perf/q28_acquisition.py
[acq-test]: ../../../scripts/perf/test_q28_acquisition.py

### Changed sales snapshots

**2026-12-27 · Owner-authorized local fixture, complete.** Test
whether a per-file count can avoid rereading stable sales files
after an append, a replacement and a whole-file removal. Stop
after these three changes. Keep the date domain and filtered
returns fixed. This is the strict two-column equality shape
from [the prior replay](#bounded-acquisition-and-refresh) on
generated data. No SF10 snapshot changed.

| Target | Exact bounds | Files read / full | Data bytes read / full |
| --- | ---: | ---: | ---: |
| Initial | [3, 3] | 2 / 2 | 3470 / 3470 |
| Append | [7, 7] | 1 / 3 | 1731 / 5201 |
| Replace | [5, 5] | 1 / 3 | 1731 / 5201 |
| Remove | [4, 4] | 0 / 2 | 0 / 3462 |

Each initial file contributes matches. The append adds four pairs.
The replacement has the same size and row count as the file it
replaces but contributes two pairs. Removing another file subtracts
one. Across changes the [refresh][delta] read two Parquet files
against eight for fresh builds. The [test][delta-test] compares
per-file counts to a full rebuild and checks totals separately
by matching each row from a pinned Iceberg scan against every
return. Duplicate returns contribute separately. NULLs never match.

For each target pin, plan the full Iceberg v2 inventory. Require
the same table UUID, schema including field IDs, fixture reader,
date set and return tuples. Reject residual filters, delete files,
duplicate paths and inconsistent totals. Bound each target to
three files, twelve rows and one MiB of data files. In this
private warehouse one writer creates immutable Parquet files at
fresh paths. Reuse counts by path under that guarantee, checking
size and row count. File order carries no identity. Read missing
files and publish the complete result in memory only for the
target inventory. Retain nothing for removed files in that result.

Reproduce with Python 3.12.16, PyIceberg 0.12.0 (sql-sqlite),
SQLAlchemy 2.1.10 and PyArrow 27.0.0 from the repository root.

```sh
python3 -B -m unittest discover -s scripts/perf/snapshot_refresh -v
```

The data bytes count whole local file buffers in the two builds.
They exclude metadata and the independent recount. The untimed
fixture measures no remote requests, latency or charges. Runtime
intervals, tariffs and infrastructure costs are unavailable.

Keep per-file contributions as a candidate when only the probe
inventory changes. A scalar alone cannot identify what to subtract
for a removed file. This fixture trades one count per file and
identity checks for fewer reads. It establishes no benefit under
real churn or arbitrary storage. Mutable paths, row-level delete
handling, actual access control, build-side changes and serving
integration remain unqualified. No persistent cache follows.

[delta]: ../../../scripts/perf/snapshot_refresh/q28_snapshot.py
[delta-test]: ../../../scripts/perf/snapshot_refresh/test_q28_snapshot.py

[Previous hotspot findings](08c-tpcds-hotspots.md) ·
[Planner evidence gates](../19-query-shape-taxonomy-and-cost-model.md#7-exit-criteria-per-layer) ·
[Shared reader selection](02d-embedded-published-reader.md#physical-tile-selection)

## Superseded

2026-12-28. Narrow the planning stop for one file 28 comparison.
The two-input observer cannot test the multiway plan. The
comparison ended at the local evidence check.

2026-12-28. The filtered observer uses the verifier from #752
because the two-column summaries omit the selector. Keep
unfiltered summaries and the SQL diagnostic unchanged.

2026-12-28. Test a bounded candidate set because both filtered
inputs exceed the complete summary limit. Keep gate 1 closed.

2026-12-28. Run both controls in the core test module. The
planning crate no longer contains the experimental comparison.

2026-12-28. Check a multi-segment delta as well as the single
replacement. Only the former exercises delivery order.

2026-12-28. Add a local managed control because a staged
segment can change under the same published pin.

2026-12-27. Bound #735 to the scalar control and one composite
comparison. The scalar path alone cannot test the joint evidence
that changed exposure in 08e.

2026-12-27. Allow gate 2 observation on PostgreSQL after the
offline checks. They cannot establish whether the same count
reaches join setup without modifying planner state.

2026-12-27. The owner allowed a separate changed-snapshot
experiment after #733. The same-pin recovery could not test
removing a nonzero contribution. The exception ends with three
local changes. Live collection and planner changes stay frozen.

2026-12-27. Narrow the #726 acquisition freeze for the owner's
bounded investigation. The existing traces permit an offline test
of selective file reads. It ends after the same-pin refresh.
Live collection, integration and changed pins remain outside it.

2026-12-27. End the single active stream from #726. The final
comparison required by #728 is recorded. No further cases or
integration follow from this exit.

2026-12-27. Replace #727's open-ended exit covering independent
layouts, uncertainty, refresh work and reuse with one bounded
comparison. The sparse count changed exposure in the SF10 controls.
The earlier constructed case also left pinned coverage, sample
bytes and amortization open. The catalog-sales replay below that
case covers two known edges only. Acquisition and refresh economics
require a separate restart.

2026-12-27. The separate grouped investigation stops at #724.
Narrowing membership bounds did not change the aggregation decision.
The numbered gates describe dependencies. Only gate 1 is active.
