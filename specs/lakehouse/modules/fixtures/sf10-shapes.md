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
second command reads a final [sweep][sweep] receipt from a pair or
diagnostic pass with `--capture-plan`. Select an arm by name.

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

## Transfer checks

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
[taxi]: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
[job]: https://github.com/gregrahn/join-order-benchmark
