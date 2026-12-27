# Capturing membership on existing PostgreSQL passes

27 December 2026 · Stock PG19.0 on Linux · [Counts and choices](stock-grouped-pass.json)
· [Joint evidence](../../06f-portable-planning.md#joint-evidence-on-a-common-subset)

**No extra object requests in the synthetic control.** Two ordinary
prepared executions supplied both filter histories. No additional
profiling SELECT read the producer. Full coverage reproduced all
eight held-out intersections. The [earlier experiment](stock-grouped-joint.md)
used eight explicit profile statements. Comparing the two experiments
does not establish a saving on a serving workload.

## Scope and accounting

Use the release FDW at `928b7eb4dd5` in a disposable database. Setup
analyzes pin 501, then the fixture uses dynamic statistics and statement
reuse, including after moving to 502. Use serial execution, JIT off,
8 MiB work memory and discourage merge and nested loop joins for capture.
Each arm starts a fresh backend with auto_explain. The control leaves
the test module unloaded. A second arm loads it with zero coverage.
The other arms capture 2,048 and 4,096 key positions respectively.

Run both forced generic and forced custom plans on both pins. For
each case use plain EXPLAIN with a separate prepared statement, then
prepare afresh and execute the original two-filter join four times.
Collect membership for (0, 1) and (1, 0). Freeze these observations
before forecasting (0, 0) and (1, 1). Check plan-cache usage and
compare ordered node signatures including costs, predicates, estimates
and execution counters. Compare each result multiset, both marginal
counts and the captured masks to independent native input. The native
checks supply no membership to the forecasts.

The [receipt](stock-grouped-pass.json) stores the common per-arm cases
once after equality checks. Bounds are in case order, then holdout
order. An unloaded module gives no forecasts. The zero-coverage arm
uses the complete marginal counts alone.

| Per arm | Statements | Catalog GETs | Object GETs | Object body bytes |
|---|---:|---:|---:|---:|
| Plain EXPLAIN | 4 | 4 | 6 | 8,492 |
| EXECUTE | 16 | 16 | 160 | 505,424 |

All four arms matched. No HEAD or LIST requests. Setup for each of
the four arms and each of the two separate control sessions used three
catalog GETs, 14 object GETs and 35,643 object bytes. The two control
sessions used only native objects after setup. The harness compares
origin totals per statement. It does not separate planning requests
inside EXECUTE or claim that plain EXPLAIN is free. The test includes
extra local calls to arm and retrieve the masks. It discards statement
duration notices. No matched elapsed times, cloud resource shape or
rates were recorded. CPU, latency and monetary savings remain unknown.

## Test module boundary

The [PG19 test module](../../../../../src/test/lakehouse/fixtures/grouped-pass.c)
wraps the existing two filtered CTE scans for one forward, unbounded
ExecutorRun on the prepared hash join. It reads the integer grouping
key after the original scan accepted the row. The wrapper restores
both callbacks on success and error. The backend holds a fixed 1,024
bytes of bitmap storage for the two references. The coverage limit
controls which positions are populated and returned. Two retained
observations in the [local harness](../../../../../scripts/perf/grouped_pass.py)
have 1,024 or 2,048 bytes of logical bit payload, excluding object,
transport and validation overhead. These are fixture sizes.

Only the synthetic host certifies the fixed query, full demand, unique
dense key domain, immutable producer, exact unary predicates and
authorization. Alias checks alone cannot prove those properties.
Require both scans to drain. Reject duplicate covered keys, bad key
positions and incomplete or contradictory observations. Retrieval is
one-shot in the next executor run by the same superuser. The fixture
checks intervening execution, savepoints, LIMIT, invalid capacities,
producer error and a non-byte-aligned cap. The backend clears state
at transaction end. No keys or masks enter the receipt, the portable
calculation or production telemetry. Never install this test module
on a serving system.

## Sensitivity of a downstream lookup

In a separate local session enable all three join methods and index
the native 4,096-row dimension on its unique key. For each positive
count through the largest observed upper bound, explain a join of
that many consecutive generated keys to the dimension, projecting a
non-indexed value. Verify the planner's generated row estimate. With
this layout PostgreSQL chose an indexed nested loop for 1–13 rows and
a hash join for 14–64 rows. The switch is observed, never a policy
threshold.

| Available positions | Feasible intersections | Same operator sequence throughout |
|---|---|---|
| None | 0–64 | Abstain |
| Half | 16–48 or 0–32 | Hash join for 16–48, abstain for 0–32 |
| Full | 32 or 0 | Hash join for 32, abstain for zero |

Check every integer in the positive interval. Abstain if zero is
possible, any plan is missing or any interior plan changes. Possible
zero cannot authorize skipping work. This compares plan shapes on a
surrogate lookup. It neither changes the original join nor measures
which candidate is faster. Real key distributions, row width, fanout,
cost settings and outer order may move or eliminate the switch.

## Reproduce

Use the [disposable fixture environment](stock-grouped-guard.md) with
stock PG19 headers, auto_explain and the offline Rust workspace available.
Use a private writable build directory for the module. Run from the
repository root with PGHOST set to the isolated Unix socket directory.

```sh
cc -Wall -Werror -O2 -shared -fPIC -I"$(pg_config --includedir-server)" \
  src/test/lakehouse/fixtures/grouped-pass.c -o "$build/grouped-pass.so"
python3 -B scripts/perf/grouped_pass.py "$build/grouped-pass.so"
python3 -BS -m unittest discover -s scripts/perf -p 'test_grouped*.py'
```

The [offline tests](../../../../../scripts/perf/test_grouped_pass.py)
reconcile the receipt and reject missing coverage, inconsistent mask
lengths, padding bits and unstable plan intervals.
