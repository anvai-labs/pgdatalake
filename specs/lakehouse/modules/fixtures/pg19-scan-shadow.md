# PostgreSQL 19 scan evidence observer

[Extract](pg19-scan-shadow.json) · local runtime · 2026-12-27

This private experiment checked the handoff of one scoped row bound.
The private harness used the proposed Rust evidence type from #693.
It used the [synthetic FDW controls](q4-consumers.md) on two pins with
recorded statistics, serial planning, reuse off and 1 MiB work memory.
The query materialized a five-column sales source and grouped pairs,
then left joined a filtered consumer and sorted all result columns.
Neither pin had deletes. Run ANALYZE on the foreign table
before comparing arms on each pin.

## Method

1. Outside planning, supply the table, snapshot, schema, ordered field
   IDs, metadata digest and witnesses for inventory, role and query
   conditions. Use the same trusted input for the Rust v1 match.
   Check rejection of a changed inventory and partial coverage.
   Use the sum of manifest records as an upper bound. Leave future
   request counts absent.
2. Compare plain JSON EXPLAIN Plan objects with the observer inactive,
   with a wrong pin and with the matching pin. Relay the bound, target
   relation and expected pin through private session settings. A test
   module chained the relation pathlist hook and checked the foreign
   table snapshot option. Only a matching pin reported the bound
   alongside planner tuples and rows. All three plans agreed and each
   plain EXPLAIN made zero requests to the local fixture.
3. With the observer inactive and matched, run EXPLAIN ANALYZE with
   buffers enabled and timing and summary disabled.
   Compare the single Foreign Scan's planned and actual rows, its
   loop count and whole-statement fixture calls and response bytes.
   Separately execute ordered SQL in each arm and check against heap
   results. Recheck the pinned input.

## Observations

| Files | Bound, plan and actual rows | Scan loops | Calls | Body bytes |
| ---: | ---: | ---: | ---: | ---: |
| 2 | 78,910 | 1 | 28 | 1,297,381 |
| 3 | 78,919 | 1 | 13 | 1,299,119 |

Both arms agreed on each pin. The extract stores one copy of the
matching counters per pin. The request pair is calls then bytes.
The earlier replay has the same counters even when the local consumer
loops 128 or 112 times. Do not multiply storage work by those loops.
No repeat scan cost or separate probe cost was isolated here.

The session settings are a single-client test transport. The hook saw
only the target, pin and bound. It could not validate the full scope
or authorize access. This leaves production integration, managed
visibility, cache reuse, parameterized paths and stale metadata open.
No serving code changed. The evidence supports no latency claim.

SHA-256 identifies private artifacts after the run. The raw plans,
harness and binaries are outside the repository. The offline check
reconstructs the compact probe JSON with Python's default encoding
and checks the counters against the separate controls. It cannot
reproduce the live assertions.

```sh
python3 -B -m unittest discover -s scripts/perf -p test_q4_consumers.py
```

## Live stock control

[Run the live control](../../../../scripts/perf/check_scan_ceiling.py)
with the stock PG19 extension installed in a disposable installation,
matching PostgreSQL tools, PyArrow and avro-python3 1.10.2. Set MODULE
to the absolute path of the installed module. From the repository
root run

```sh
python3 -B scripts/perf/check_scan_ceiling.py \
  --bindir "$(pg_config --bindir)" --module "$MODULE"
```

This separate test starts a temporary socket-only cluster and a
loopback origin. ANALYZE one foreign table, then point the same
relation at another Iceberg table with the same schema and a different
UUID. Preserve stale recorded statistics deliberately. Compare that
estimate to the new destination's published ceiling offline. Never
reuse the old inventory to describe the new one.

With the stock PG19 package from #698, 4,096 recorded rows exceeded
a ceiling of 2,048. The reverse control had 2,048 recorded rows
against a ceiling of 4,096. The bound alone cannot establish an
underestimate. Both dynamic plans already estimated the right row
count. The getter supplied diagnostic detail only.

Each SQL helper call uses a fresh backend. Compare dynamic planning
at warning and debug1 message levels. Check plain JSON plans, actual
scan rows and loops, and ordered results against generated IDs.
For each pair compare method and path counts and aggregate response
bytes. Print a separate request and byte pair for plain planning,
EXPLAIN ANALYZE and ordered SQL. The last two include planning.
These checks do not isolate CPU cost, qualify a latency benefit or
cover managed visibility. The live control uses the shipped getter.
The older experiment above used a private session transport.

## Projection sensitivity

**Local runtime, 2026-12-27.** The [untimed check][shadow] uses the
stock PG19.0 FDW from `928b7eb4dd502eb6dd72acdc449e4f305ab6f72e`.
The local module's SHA-256 was
`60ad8c838bb00077144bc677bee30746ef3cb6fe145628f8b8c98b962b44b7cb`.
Run from the repository root with the installation above. This run
used Python 3.12.16, psycopg 3.3.11, PyArrow 27.0.0 and avro-python3
1.10.2.

```sh
python3 -B -m unittest discover -s scripts/perf \
  -p test_scan_projection_shadow.py
python3 -B scripts/perf/scan_projection_shadow.py \
  --bindir "$(pg_config --bindir)" --module "$MODULE"
```

Use the four queries99 file numbers below with synthetic rows and
only the required columns. Each table has one immutable Parquet
file at fixture snapshot 501. The fixture copies footer sizes to
manifest field IDs. Compare results with native PostgreSQL over the
same rows. Each join query returned one row. This small input cannot
reproduce the historical timeouts or establish generalization.

In separate backends with dynamic sizing and reuse off, compare
warning and DEBUG1 messages. Force a generic prepared plan. Check
plain EXPLAIN plans, analyzed scan loops, fully fetched results and
per-phase method, path and response length multisets across arms.
PREPARE made no requests. Planning first occurred at EXPLAIN EXECUTE.
Neither arm read Parquet during planning. The first execution, repeat
and separate EXPLAIN ANALYZE had matching request and byte counts
per case. Node timing and the execution summary were disabled.

Before executing, sum PostgreSQL's displayed serial foreign scan costs
once per planned node. Hold rows and decode cost fixed. Replace only
the I/O term of [read planning][planning] at ten units per page.
Compare floor(input rows / 100) with ceil(projected bytes / 8192),
each at least one per scan. Require a matching multiset of relation
IDs and snapshot IDs. The sum needs no pairing of repeated aliases.
This sensitivity test uses known fixture input counts. The numbers
are single-pass scan costs, excluding joins, startup probes, range
geometry, cache effects and repeat demand.

| Case | Scans | Host | Shadow | Projected B | Parquet B |
| --- | ---: | ---: | ---: | ---: | ---: |
| Wide | 1 | 251.20 | 81.20 | 19300 | 19629 |
| Narrow | 1 | 251.20 | 61.20 | 99 | 428 |
| Wide rows | 1 | 251.20 | 1031.20 | 798274 | 799232 |
| Rescan | 1 | 217.07 | 47.07 | 19300 | 58887 |
| q28 | 8 | 133.09 | 103.09 | 12462 | 20523 |
| q18 | 8 | 133.17 | 93.17 | 7367 | 15428 |
| q54 | 5 | 103.03 | 63.03 | 6961 | 12568 |
| q68 | 19 | 243.67 | 203.67 | 10539 | 23737 |

Wide and narrow select integer columns. Wide rows selects a single
text column from a separate file with the same 2,048 input rows.
Each distinct value occupies 384 ASCII bytes before Parquet encoding.
The fixture writes without compression. The 20 pages from the row
heuristic become 98 blocks at 8 KiB each. This raises the offline
score by 780 units. The check requires both the host cost tie with
wide and the increase. It establishes sensitivity in both directions.
Whether the change improves plan choice remains open.

Parquet B counts data responses for **one execution**, including all
loops. The correlated rescan ran three loops. The other foreign scans
ran once each. The two q68 CTE scans each ran once and contribute no
foreign scan charge. The shadow splits the tied width controls but
cannot recover the repeat count or predict fetched bytes by itself.

| Case | Plan calls | Plan body B | Execution calls |
| --- | ---: | ---: | ---: |
| Wide | 5 | 5882 | 10 |
| Narrow | 5 | 5882 | 8 |
| Wide rows | 5 | 5735 | 10 |
| Rescan | 5 | 5882 | 22 |
| q28 | 25 | 43484 | 76 |
| q18 | 25 | 43484 | 68 |
| q54 | 17 | 29710 | 50 |
| q68 | 53 | 87010 | 173 |

Calls include catalog GETs and object GETs and HEADs. JSON output
separates catalog bytes from object bytes and includes SQL hashes
and native result fingerprints. No elapsed times, deployment shape
or tariff were collected. Withhold latency and monetary comparisons.

[shadow]: ../../../../scripts/perf/scan_projection_shadow.py
[planning]: ../../../../src/backend/access/lakehouse/read_planning.c

## Repeat demand

**Local runtime, 2026-12-27.** The same [check][shadow], module and
commands above include four controls for the wide projection. Each
plans one scan of the same file with 19,300 projected bytes. The
correlated aggregate sums IDs below the outer value for each of
three values. Materializing its input moves the repeated reads to
a CTE scan. A zero-length outer series skips the correlated scan.
The last control repeats the direct query with
`lakehouse.skip_file_head` on. The fixture turns it off otherwise.

Before each control, predict execution requests and response bytes
from the wide execution. Charge one catalog and three metadata GETs
once, even on a skip. Repeat the Parquet counts per hypothesized
full pass, dropping the HEAD in the last control. The fixture sets
the pass counts from the query shapes before planning. This tests
accounting given demand. It cannot predict demand in a new plan.

| Case | Passes | Rescans | Groups | HEAD | GET | Parquet B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Wide calibration | 1 | 0 | 1 | 1 | 5 | 19629 |
| Direct | 3 | 3 | 3 | 3 | 15 | 58887 |
| Buffered | 1 | 0 | 1 | 1 | 5 | 19629 |
| Skipped | 0 | 0 | 0 | 0 | 0 | 0 |
| Direct without HEAD | 3 | 3 | 3 | 0 | 15 | 58887 |

HEAD and GET count Parquet requests only. All four predictions
matched the observed totals. All three nonempty controls returned
the same rows. The buffered CTE scan ran three loops. The serial
foreign scan loops matched the stated passes. Rescans and groups
are the FDW rescan calls and row groups examined in the separate
EXPLAIN ANALYZE. Check these independently of the origin log.
Adding one to rescan calls would overcount the direct case. Stock
EXPLAIN exposes no direct count of opened files. Leave it unknown.
Neither HEAD requests nor examined groups can stand in for opens.

## Qualification still open

The [archive](tpcds-join-cardinality/plan-selection.json)
predates this observer. Track each case for 08d gate 4.

| Case | Role | Outstanding comparison |
| --- | --- | --- |
| q28 | Primary | Account for timeouts and probe work |
| q18 | Primary | Separate request savings from estimation changes |
| q54 | Held out | Include timed-out controls |
| q68 | Held out | Check for increased requests with better estimates |
| Q4 | Outside family | Separate local spool work from storage passes |

Keep the LAN, shaped SF10 and managed-cut comparisons pending.
Include matched latency and requests, independent probe costs and
equal row-group coverage for concurrency controls. No default change
follows from the local observation.
