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
