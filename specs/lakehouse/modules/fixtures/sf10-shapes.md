# SF10 plan shapes and estimation gaps

**2026-12-27 · Offline replay.** Index all 103 statements from the
99 TPC-DS templates. Keep the two variants of templates 14, 23, 24
and 39 together in every split. Numbers below are file ordinals.
The [historical sweep][csv] supplies `sweep_status` by ordinal from
the dynamic PostgreSQL arm only, regardless of the optional `--arm`.
Dynamic completed 102 statements and timed out on 82. Recorded
completed all 103. The CSV does not establish SQL or pin identity
with another run. The [plan archive][zip] used
here supplies detailed SF10 records for 18 and 28. The other 101
have no records from this archive. Missing evidence stays missing.

## Accumulation

Run from the repository root. Keep output private. The optional
second command reads a final [sweep][sweep] receipt captured with
`--capture-plan`. Select the arm by name for pair and diagnostic
passes. For a [plan pass][plan], use `cold` or `warm` to index plain
EXPLAIN features under `planning`, without execution labels. Check the
full set of table bindings first. See the 08c sweep instructions.

```sh
python3 -B scripts/perf/sf10_shapes.py > index.jsonl
python3 -B scripts/perf/sf10_shapes.py --sweep "$RECEIPT" \
  --arm "$ARM" > comparison.jsonl
python3 -B -m unittest discover -s scripts/perf -p test_sf10_shapes.py
```

Keep one file per receipt and arm. Version 1 indexes the current
sweep SQL by SHA-256 after the driver's normalization. Keep receipt
digest and arm for provenance. Require SQL identity for captured
plans. Keep missing arms, excluded failures or pair mismatches and
absent documents separate. The optional analysis is a separate
EXPLAIN ANALYZE. Never attach its rows to a timed sample or assume
its plan was the timed plan. Check the original settings, source,
package, authorization, pins and typed results before comparing runs.

The ordered features use preorder with child counts. The shape hash
uses operator, child count, filter presence, parent role, join type
and parallel awareness. Plan rows, width and cost are separate.
Exclude SQL text, aliases and actuals from the key. The key groups
candidates for study. It proves neither identical predicates nor
equivalent demand. Analysis labels use EXPLAIN rows per loop.
The locked archive alone uses preorder as node ID. Its reader events
count total rows and loops separately.

## Matched comparisons

Check the [shadow receipt][shadow] and its replay archive by digest,
then match SF10 pins, SQL and the direct date-key hash joins. Use
estimated rows in the executed hash control's reader event. The
standalone native estimates in [08f][results] came from a different
initialization. Compare against the archived shadow estimates only
where the held-out rows agree and the join ran once. Error below is
the larger of estimate / actual and actual / estimate.

| File | Fact | Actual | Host error | Shadow error |
| --- | --- | ---: | ---: | ---: |
| 18 | Store sales | 803599 | 23.43 | 1.03 |
| 18 | Store returns | 404102 | 39.05 | 1.01 |
| 18 | Catalog sales | 1594247 | 29.89 | absent |
| 28 | Store sales | 259750 | 22.97 | 1.04 |
| 28 | Store returns | 261255 | 32.70 | 1.01 |
| 28 | Catalog sales | 1498004 | 36.38 | absent |

The separate build-domain acquisitions used 26 logical reads and
467770 body bytes for 18 and 30 reads and 467410 bytes for 28.
Count each acquisition once per recorded query, including domains
shared by multiple edges. Keep this probe work out of execution.
No new statistics or timed samples were collected.

| File | Arm | Status | Opens | Logical reads | Body bytes |
| --- | --- | --- | ---: | ---: | ---: |
| 18 | ordinary | timeout | unknown | 6071 | 144844601 |
| 18 | hash | complete | 139 | 15272 | 270701580 |
| 28 | ordinary | timeout | unknown | 2908 | 150429809 |
| 28 | hash | complete | 139 | 15602 | 405975384 |
| 28 | mixed | complete | 139 | 15602 | 405975384 |

Reads count successful backend origin HEAD and GET operations.
Catalog, retries and in-flight work are outside this scope. Timeout
counts are partial. One pass over each occurrence's entire inventory
would touch 139 files. Actual opens come from the completed events.
The two hash plans share a shape and open count but differ in bytes.
The mixed plan used supplied actual counts as diagnostic inputs.
Its materialization ran 259750 loops with eight foreign scan loops
in total. It cannot serve as an independent prediction target.

## Refresh order

The December 4 replay and December 13 sweep predate projected-byte
reporting. Keep them as history. Before timing a new build, reserve
the rig and origin under RULES §10.2. Check the six UUIDs, snapshots,
file inventories and schemas for 18 and 28. A changed pin starts a new
cohort. Preserve the old timeouts and include new ones in the record.

Start with 18 and 28. Record the artifact digest, effective settings,
planning and execution requests, projection evidence and typed result
on each pin. Freeze estimates before execution. Compare at the same
coverage and keep separate probe and analysis costs. Size the full
103-statement sweep from this pilot. Check the remaining tables and
pins before expanding. The index alone cannot certify freshness.

## Pinned projection pilot

**2026-12-27 · Local runtime evidence.** The owner confirmed the
coordinated quiet reservation on the LAN query and storage machines
from 17:30 to 19:00 UTC. Released at 17:44 UTC. PostgreSQL and Docker
were present on both, with runner listeners, browser and agent
processes on the query machine and nginx, Garage and Lakekeeper on
storage. No assumption of idle machines or cold storage.

The [receipt](sf10-projection.json) identifies the Linux fork build
by source and installed module digest. Use a Meson release build with
`-Ddatalake=enabled`, private PG20devel with lakehouse preloaded and
publisher off, one role and six public-schema foreign tables pinned
to the [archive][zip] SF10 manifest. Match table UUID, current snapshot,
file count and physical rows. Check zero delete files and current
field order against the reference attachment. Match sorted file path,
row count and size tuples on the private attachments. Recheck the
reference inventories and schemas after the run. These checks passed.
The archive does not certify historical schema identity.

ANALYZE each table once before the pairs. Use the sweep SQL and
recorded settings with a fresh backend per sample. Pair client message
levels warning and debug1 in that order for 18 then 28. Reverse both
orders for the second pairs. Two samples per level per file, all
completed. Reset origin and request counters before each phase.

1. PREPARE recorded zero object reads and catalog config and table GETs.
2. Plain verbose JSON EXPLAIN EXECUTE planned the forced generic plan.
   Each observation had 25 whole reads, 186266 body bytes, one catalog
   config GET and six table loads. No extra reads were visible with
   debug1. Keep client EXPLAIN milliseconds separate from execution.
3. Save the plan fingerprint and features before executing. For debug1,
   match published projection bytes by relation OID and snapshot with
   multiplicity. Freeze the offline score before execution.
4. Time EXECUTE through fetch-all on the client. Each backend reported
   two generic uses and zero custom uses. Each execution had six
   catalog table loads. Record one-minute query host load before and
   after. Plan fingerprints and typed results agreed within each file.
   Typed results matched the archived hash controls. File 18 returned
   no rows and 28 returned one, a weak check on row semantics.

Replay with `python3 -B -m unittest discover -s scripts/perf`
and `-p test_scan_projection_shadow.py`. Scans list relation, estimated
rows and displayed total cost. Projection lists relation, snapshot
and a multiset of byte counts. Substitute local relation numbers for
OIDs. Check each serial cost at scale one before replacing the
ten-unit page term with ten units per 8192-byte projected block,
rounding up per scan with a minimum of one. Sum once per scan.

| File | Host scan sum | Shadow sum | Projected bytes | Body bytes | Reads |
| --- | ---: | ---: | ---: | ---: | ---: |
| 18 | 5794370.55 | 1463410.55 | 253011743 | 255439543 | 853 |
| 28 | 5794365.97 | 1628535.97 | 388283822 | 390713347 | 1216 |

Execution totals per sample include whole and range reads. HTTP
attempts are unknown on this route despite a zero scoped counter.
Both shapes matched. Each execution opened 139 files and examined
139 groups across eight scan loops with zero rescans. The host page
term was identical. Projected size distinguished the two workloads
but excludes other work such as metadata reads. The scores are in
planner units. Neither arm fed them to the planner. No speedup or
calibration follows from the difference.

Hash joins list event node, estimated rows and actual rows, one loop
each. The direct date joins at nodes 6, 12 and 17 underestimated by
23 to 39 times across the two files. Changing the page term leaves
that error intact. Keep these estimates separate from the historical
join experiment. Reader settings and build differ from that archive.

The eight executions took 344.41 seconds in sum and returned 2.58 GB
of origin bodies. At this two-file mean, four executions each across
103 statements would need about 4.9 hours and 133 GB before planning
and setup. This is capacity arithmetic for a single shape. Inventory
the other pins and plans first, then budget separate reservations by
shape and timeout risk. The wider sweep and 08d gate 4 remain open.

No monetary comparison. The pilot lacks complete launch intervals,
allocated vCPU and memory, dated regional rates, GET, HEAD and LIST
attempt coverage, and storage and network charges.

## Planning inventory for offline join work

**2026-12-27 · Local runtime evidence.** Which plans show direct
joins like the six pilot edges? Does backend reuse change estimates?
The owner confirmed a planning-only reservation on the LAN query
and storage machines from 18:59 to 19:44 UTC. Released at 19:02:54
UTC. Other processes observed on the query machine included PostgreSQL,
Docker, Trino, a runner listener and agents. Garage and Lakekeeper
served the fixture. No idle or cold cache assumption.

Build the Linux fork as for the pilot. The first line below is the
source Git commit ID. The next three are SHA-256 digests of the module,
private reference inventory and sweep receipt, in that order.

```text
ca6a105917bf8b2afeb7ebc4c4457fcd50cbd5d0
e2d486c22d4bbcaae1bfaf6b059d6234d0610211efc63eda483e57632ba1d993
6514cff197108404eb335ecf9e45cd3cd341af9ec3ca1167c29733a547e1253d
84b6867e4f5e6e132963cb126c427df62c639f25f2b2029e607cf16977cace34
```

Repeat the pilot inventory checks with all 24 bindings. The six
archived pins matched. Pin the other 18 at their current snapshots.
The reference inventory matched again after planning. In total,
330 files and 191496668 physical rows. Use fresh attachments without
ANALYZE. Run the [plan pass][plan] with capture, dynamic statistics,
scale one, guard on, 64 MB work memory, no parallel workers per
Gather, JIT off, reader cache off and join key pruning off. Retain
statement reuse and catalog config caching. Each file used a fresh
backend then the shared backend. Keep the ordering fixed.

| Backends | Plans | Table loads | Logical origin reads | Body bytes |
| --- | ---: | ---: | ---: | ---: |
| 103 fresh | 103 | 505 | 1874 | 12430426 |
| One reused | 103 | 24 | 82 | 407957 |

All 103 pairs had identical JSON Plan objects. Each pass covered
88 shapes, 776 foreign scan nodes and 35 nested loops across 17
statements. In each pass 87 statements contained 157 candidate
joins in total, including all six pilot edges. Count serial inner
hash joins without a join or output filter. Require an unfiltered
foreign scan and a Hash over a filtered foreign scan, both leaves.
Match only a single printed equality between simple alias-qualified
columns in probe then build order. This structural count establishes
neither field identity nor strict operator semantics.

Keep these estimates separate from the analyzed pilot. No benchmark
SQL execution, actual rows, timing comparison or price claim here.
The counters exclude HTTP attempt coverage. Launch intervals,
resource allocations, rates and storage and network charges are
unpriced. Retain both plan indexes privately. No training labels.

## Transfer checks

**Deferred.** The offline 08d gate 1 work authorizes no model fitting,
timed sweep, spec 19 selector, external workload or serving change.

Use all statements for coverage. Freeze whole template families
before fitting. Keep 54 and 68 reserved under [08d][gates]. Avoid
using outcome labels to select a split. Compare the host, a single
changed estimate and the combined alternative on matched inputs.
Track abstentions, errors, timeouts, probe work, latency, requests,
bytes and memory separately. Keep cardinality gains distinct from
changes in plan choice or measured work.

Treat shape as one input alongside scoped statistics, coverage,
projection, tile geometry, policy, cache conditions and available
resources. Use features known at decision time. Record actual opens,
groups, repeats, bytes and grant outcomes as labels. Keep format
decoding in the reader and relational choices in the host. Never
dispatch on a benchmark ID, table name or storage format alone.

After freezing the model, use [NYC Taxi][taxi] for time filters,
projections, aggregation and zone joins. Add the [Join Order
Benchmark][job] for correlated multiway joins on a second schema.
Pin authorized data and queries first. Also vary file layout and
partitioning independently of schema. Transfer across file formats
needs a separate matched test when another reader is available.
These are proposed checks. No external data or release claims here.

[csv]: sf10-gap/cohorts.csv
[zip]: tpcds-join-cardinality/scale-plan-replay.zip
[shadow]: shadow-integer-join.json
[results]: ../08f-shadow-estimates.md#results-and-promotion-gate
[gates]: ../08d-join-cardinality.md#implementation-gates
[sweep]: ../../../../scripts/perf/tpcds_sweep.py
[plan]: ../08c-tpcds-hotspots.md#sweep-evidence-contract--2026-12-13
[taxi]: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
[job]: https://github.com/gregrahn/join-order-benchmark
