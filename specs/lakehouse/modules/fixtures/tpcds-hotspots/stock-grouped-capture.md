# Capturing repeated grouped joins on stock PG19

26 December 2026 · Isolated synthetic Iceberg control ·
[Numeric receipt](stock-grouped-capture.json) ·
[Host responsibilities](../../08f-shadow-estimates.md#grouped-execution-inputs) ·
[Portable bounds](../../06f-portable-planning.md#bounds-from-a-saved-grouped-execution)

**Keep filter overlap diagnostic.** Two references that each retain half
the keys can agree everywhere or nowhere. The independence calculation
gave 1,024 rows in both cases. It also underestimated a rare aligned
filter by 64 times. A hot input key changed the aggregation work without
changing the number of groups. Treat group state, overlap and input work
as separate quantities.

## Procedure

The [profiler](../../../../../scripts/perf/grouped_capture.py) used a
disposable local PostgreSQL 19.0 database with the stock FDW from
`7ab5a44bf1687108c2bba01acc4985a269793bef`, PyArrow 20.0.0 and
psycopg2 2.9.9. The FDW library SHA-256 was
`3513f253e89190f22c30c69b877a41cab6cbc3e43445a7a5f62a80afae3e17d0`.
Run `python3 scripts/perf/grouped_capture.py` on a trusted disposable
PG19 socket selected by PGHOST, with the stock extension and matching
auto_explain installed and the Rust workspace available offline.
The test creates a temporary source and rolls back the database changes.
It requires privileges to load modules and create a foreign server.
Use synthetic inputs only. auto_explain can log SQL and plan text.

The loopback fixture serves one pinned Parquet file and a position
delete. The live rows comprise 4,096 distinct keys and 12,288 additional
copies of key zero. The first five cases exclude those copies and the
next five include them. All keys feed a materialized grouped producer.
Two references join on the same non-null key without a residual. With
`x = key % 2` and `y = (key / 2) % 64` using integer division, the
filters below refer to the maximum of each indicator per key.

| Filters on left and right | PG estimate, uniform / hot | Independence | Actual on both |
|---|---:|---:|---:|
| x = 0 and y < 32 | 5 / 7 | 1,024 | 1,024 |
| x = 0 and x = 0 | 1 / 1 | 1,024 | 2,048 |
| x = 0 and x = 1 | 1 / 1 | 1,024 | 0 |
| y = 63 and x = 1 | 1 / 1 | 32 | 32 |
| y = 63 and y = 63 | 1 / 1 | 1 | 64 |

PostgreSQL estimated 2,800 groups on uniform input and 4,096 on hot
input. Both produced 4,096. ANALYZE gave the same domain as the local
distinct count. The unfiltered domain, grouped rows and per-reference
counts were the only inputs to the
[Rust example](../../../../../src/backend/access/lakehouse/core/pgdatalake-core/examples/grouped_overlap.rs).
Each case used one instrumented warmup. The prediction was computed
before six later executions. It never received the observed join result.
All 70 FDW results matched the complete sorted native key multiset.
The possible interval covered all 60 repeats. Independence predicted
24 exactly. Directly repeating the previous join count matched all 60
under the identical snapshot, statement, role, demand and settings.
These are repetitions of ten deterministic cases. They provide no
out-of-sample evidence across changed bindings or snapshots.

## Capture and cost

Recorded statistics, reader reuse off, serial execution, 8 MiB work
memory and a hash join isolate the comparison. For each case, the
three pairs ran off/on, on/off, off/on. Each cell reports median
(minimum–maximum) milliseconds for three samples. Client time covers
execution, fetching rows and receipt of any auto_explain notice.
It excludes changing settings, parsing the notice, verifying results
and running the forecast. The warmup is excluded from timed samples.

| Input | Filter pair in table order | Capture off | Capture on |
|---|---:|---:|---:|
| Uniform | 1 | 10.43 (10.30–10.94) | 10.62 (10.54–10.84) |
| Uniform | 2 | 10.89 (10.35–11.75) | 10.35 (10.15–10.74) |
| Uniform | 3 | 10.19 (9.87–10.91) | 10.22 (10.18–10.35) |
| Uniform | 4 | 10.14 (9.65–11.22) | 9.75 (9.74–9.97) |
| Uniform | 5 | 10.97 (10.10–11.10) | 9.91 (9.78–11.57) |
| Hot | 1 | 11.65 (11.59–12.95) | 11.60 (11.50–12.13) |
| Hot | 2 | 12.06 (11.95–12.80) | 11.89 (11.82–12.34) |
| Hot | 3 | 11.75 (11.56–12.74) | 11.57 (11.54–11.74) |
| Hot | 4 | 12.41 (11.03–12.49) | 11.25 (11.20–13.41) |
| Hot | 5 | 11.12 (11.11–12.03) | 11.48 (11.31–11.77) |

Every execution used one REST GET, 13 object GETs, zero HEADs or
LISTs and 34,199 object bytes. Setup including ANALYZE used three REST
GETs, 18 object GETs, zero HEADs or LISTs and 41,136 object bytes.
The complete local pass took 2.255 seconds from connection setup
through cleanup, including forecast processes. Capture added zero
observed object requests. These short samples establish no reliable
latency effect. There was no cloud launch. The rig has no declared
EC2 shape, provider storage duration or network tariff, so Spot,
On-Demand and total provider costs are unpriced.

The receipt holds one numeric prior per case. Each consumer triple
gives planned rows, passed rows and removed rows. The capture schedule
and origin indices include the warmup. The later row counts and
elapsed times exclude it. Origin indices address the shared array of
observed counters. LIST is absent from the array because the fixture
rejects unrecognized paths, including bucket listings.

## Changing one binding or snapshot

26 December 2026. Rebased the isolated experiment onto `1cd9ff597d7`
and rebuilt the stock release FDW including the earlier local planner
changes. The library SHA-256 was
`4cecd85a1e98734951ff48c3719bd582b624e05dde6f808d45bd0bad726c3a75`.
Rerunning the ten cases above reproduced all counts, forecasts, results
and origin profiles across the 70 executions. The timings above remain
those of the original build.

Run `python3 scripts/perf/grouped_scope.py` under the same disposable
PG19 conditions. The [new receipt](stock-grouped-scope.json) covers
eleven instrumented statements against one synthetic Iceberg v2 table
with two immutable snapshots. Snapshot 501 has `x = key % 2`. Snapshot
502 replaces the file and sets `x = key % 4`. Both have the same
4,096 keys, with `y` as above. Setup runs ANALYZE once at 501.
The fixture verifies the pinned object read and compares each result
to the native PostgreSQL multiset. Every result matched.

| Execution | Pin | Filters | Prior forecast | Actual |
|---|---:|---|---:|---:|
| 1 | 501 | x = 0, x = 0 | No history | 2,048 |
| 2 | 501 | x = 0, x = 0 | 2,048 | 2,048 |
| 3 | 501 | x = 0, x = 1 | Withheld | 0 |
| 4 | 501 | x = 0, x = 1 | 0 | 0 |
| 5 | 501 | x = 0, x = 0 | Withheld | 2,048 |
| 6 | 502 | x = 0, x = 0 | Withheld | 1,024 |
| 7 | 502 | x = 0, x = 0 | 1,024 | 1,024 |
| 8 | 502 | y = 63, y = 63 | Withheld | 64 |
| 9 | 502 | y = 63, y = 63 | 64 | 64 |
| 10 | 502 | x = 0, y = 63 | Withheld | 0 |
| 11 | 502 | x = 0, y = 63 | 0–64 | 0 |

Only the immediately preceding event is eligible. The forecast runs
before the new execution. Changing one parameter at execution 3 or
just the snapshot at execution 6 invalidates the prior counts. Even
an empty prediction is checked by executing the full query. Opposite
values on one output prove disjointness under the fixture's strict
integer semantics. Different outputs retain a range.

The local correctness pass took 1.306 seconds including setup, native
controls, subprocesses and cleanup. Each statement used one catalog
GET and 11 object GETs. Object bytes were 31,397 at 501 and 31,917 at
502. Including setup, the origin saw 14 catalog GETs, 135 object GETs,
zero HEADs or LISTs and 384,130 object bytes. This pass has no timed
comparison or provider cost claim. The local cost limitations above
apply. This is a typed synthetic template, with no general SQL matcher
or serving integration.

## Checking PostgreSQL expression trees

26 December 2026 · [28 paired cases](stock-grouped-tree.json) ·
[Stock PG19 observer](../../../../../src/test/lakehouse/fixtures/grouped-proof.c)
· [TAP runner](../../../../../scripts/perf/grouped_tree.py)

The isolated session used the rebuilt stock FDW and snapshot 501 described
above. The observer inspected the analyzed PostgreSQL query before passing
it unchanged to the previous planner hook. It checked both CTE references,
the single grouping variable, explicit exclusion of null keys, a plain key
projection, one strict equality join and one entire equality filter per
reference. It accepted only direct built-in int4 minimum and maximum
aggregates. An explicit cast can disappear in analysis, so the test also
used the raw parse tree to reject casts, collations, parameters and
non-integer literals. This extra parse is confined to the experiment.

| Accepted case | Portable bounds | Actual rows |
|---|---:|---:|
| Same predicate, project left key | 2,048 | 2,048 |
| Same predicate, project right key | 2,048 | 2,048 |
| Distinct values on one output | 0 | 0 |
| Different outputs | 0–64 | 32 |
| Renamed CTE, reordered outputs and reversed comparisons | 64 | 64 |

The other 23 cases received no proof. They include a user-defined
operator backed by the built-in int4 equality function, explicit casts,
NULL and null-safe comparisons, residual filters, two filters on one
side, a second grouping key, computed projection, outer join and LIMIT.
The observer checks operator identity as well as function identity.
One earlier test admitted a computed projection. The final check requires
a direct reference to either joined key.

The notice contains only output and class ordinals or an unknown marker.
The fixture maps scans to the two original references, verifies full
consumption and sends only those ordinals, group count and passed/removed
counts to the portable Rust calculation. This evaluates evidence from the
same execution. It is neither a forecast for changed inputs nor a serving
rewrite.

Each case ran on native PostgreSQL, then on the FDW before and after
loading the observer. Both FDW results matched the native multiset.
The paired FDW runs agreed on operator sequence, join types, estimated
rows, widths, startup and total costs, actual rows, loops, filter removals
and origin counters. Each case records one common I/O profile for both
arms. The full local pass including setup and cleanup took 1.604 seconds.
Including setup once, the fixture observed 61 catalog GETs, 580 object
GETs, zero HEADs or LISTs and 1,785,219 object bytes. This correctness
pass establishes no latency improvement or cloud cost. There was no
provider launch, capacity assignment or storage tariff.

Reproduce in the disposable Linux PG19 environment above. Use trusted
sources and matching server headers. The test module stays outside the
extension build. The backend drops the hook on disconnect.

```sh
probe_dir=$(mktemp -d)
cc -O2 -Wall -Werror -Wmissing-prototypes -fPIC -shared \
  -I"$(pg_config --includedir-server)" src/test/lakehouse/fixtures/grouped-proof.c \
  -o "$probe_dir/grouped-proof.so"
python3 scripts/perf/grouped_tree.py "$probe_dir/grouped-proof.so"
```

## Prepared executions and a parameter check

26 December 2026 · [TAP runner](../../../../../scripts/perf/grouped_prepared.py)
· [Numeric receipt](stock-grouped-prepared.json) ·
[Host contract](../../08f-shadow-estimates.md#prepared-grouped-executions)

Run `python3 scripts/perf/grouped_prepared.py "$probe_dir/grouped-proof.so"`
with the updated test module compiled as above. The isolated stock PG19
FDW and two Iceberg pins are the same as in the scope check. Each side
of the join filters the same grouped output by strict int4 equality.
The left reference uses parameter 3 and the right uses parameter 1.
Slot 2 is deliberately unused. The test checks the plan origin against
changes in `pg_prepared_statements` after every EXECUTE.

Each mode executes the same ten steps. The first eight use pin 501 with
left/right pairs (0,0), (0,0), (0,1), (0,1), (1,1), (0,0), (NULL,0)
and (0,0). Steps nine and ten repeat (0,0) after switching to pin 502.
The observer deferred both generic and custom comparisons to execution.
It reused counts only at steps 2, 4 and 10, giving 2,048, 0 and 1,024
rows respectively. The fixture generated the forecasts from the known
typed inputs before execution and checked the observed classes during
execution. NULL yielded unknown. Steps five and six had equal class
labels and different values. Step nine changed only the snapshot.

The baseline and observer agreed on native result multisets, root
costs and estimates, plan origin, foreign scan loops and origin I/O.
The forced generic arm planned twice, including invalidation after
the pin changed. Forced custom planned ten times. Automatic mode first
used five custom plans, then five generic ones, with seven observed
planning calls. EXPLAIN without execution and a missing argument
produced no bound evidence. Reusing the statement name after DEALLOCATE
with a mixed constant and parameter, an explicit cast or a bigint
parameter yielded no proof.

### Diagnostic SQL condition

The separate SQL control added `AND $1 = $3` while retaining the join
and both original predicates. In this fixture there is one group per
non-null key. A joined pair must reference the same materialized group,
so the two filters on its same integer output must agree. PostgreSQL
applied a one-time filter before the foreign scan for both conflicts and
the NULL. The observer did not insert this condition.

| Mode | Original object GETs | With condition | Original object bytes | With condition | Custom executions before / after |
|---|---:|---:|---:|---:|---:|
| Forced generic | 100 | 79 | 314,330 | 233,081 | 0 / 0 |
| Forced custom | 93 | 79 | 287,247 | 233,081 | 10 / 10 |
| Automatic | 100 | 79 | 314,330 | 233,081 | 5 / 10 |

Each column covers one ten-execution sequence per mode. Each sequence
also issued ten REST GETs. A skipped scan still required three object
GETs and 4,246 bytes. The custom plan already skipped the NULL case
without the extra condition. The automatic result includes a change in
plan selection. No planning CPU or per-query latency benefit was measured.

The receipt stores one common set of counters for the two matching
original arms under `results`. The `planned` field records an observer
notice. It is null in `guarded`, where the module was absent. Across
90 main executions and three replacement statements all result multisets
matched native PostgreSQL. Including setup and decline checks, the local
pass took 2.335 seconds and issued 96 catalog GETs, 867 object GETs,
zero HEADs or LISTs and 2,660,687 object bytes. There was no provider
launch or declared cloud resource shape. Dollar costs remain unpriced.
These ten bindings are synthetic, with two conflicts and one NULL.
The result does not establish savings for a workload with other rates.
