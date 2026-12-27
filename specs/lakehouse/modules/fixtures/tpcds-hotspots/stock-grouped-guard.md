# One-time equality checks on prepared grouped joins

26 December 2026 · Isolated Linux PG19 FDW · [Paired samples](stock-grouped-guard.json) ·
[Host boundary](../../06f-portable-planning.md#necessary-parameter-equality-in-shadow)

**Keep this in shadow.** With five conflicting parameter pairs in ten
executions, automatic planning saved 35 object GETs and 135,415 bytes.
On the quieter repeat the client median fell from 84.15 to 62.57 ms.
Without conflicts, request counts were unchanged and the timing ranges
overlapped. The position of one conflict changed plan selection even
with identical I/O. These synthetic rates cannot set a serving threshold.

## What can be skipped

The [prepared control](stock-grouped-capture.md#prepared-executions-and-a-parameter-check)
joins two references to one materialized aggregate on its unique
non-null key. Each joined pair has the same maximum integer value.
For a row to pass both strict filters, parameters 3 and 1 must compare
equal. The PG19 observer reports output and slot ordinals in reference
order. The original offline Rust control returned slots 1 and 3. The
PostgreSQL fixture now checks the same ordinals locally. Only the experiment
adds `AND $1 OPERATOR(pg_catalog.=) $3` to a copy of this exact template.
All original predicates and the join remain. No planning hook rewrites
a serving query.

Only this disposable, authorized synthetic input has an explicit
skip-safety certificate. The runner checks eleven declines covering
unknown or required evaluation, different outputs, repeated slot,
cast, outer join, limit, extra consumer, security barrier, division and
volatile input. In a separate negative control the original conflicting
query raised division by zero while a forced guard returned no rows.
A syntactic match cannot establish that skipping checks, effects or
errors is acceptable.

## Measured work

Use pin 501, 4,096 groups, recorded statistics after ANALYZE, reuse off,
8 MiB work memory, serial plans, JIT off, merge and nested loop joins
discouraged and auto_explain logging disabled. Each sample times PREPARE
and ten EXECUTEs including local fetches. Each zero in `pattern` gives
2,048 rows for equal inputs. Each one gives zero rows for unequal inputs.
Compare sorted results against native PostgreSQL outside the timer.
Each pass verified 900 executions. For each pattern and mode take three
pairs in original/guard, guard/original, original/guard order with fresh
prepared statements. Do not pool the two host conditions.

| Conflicts | Original GETs | Guard GETs | Original bytes | Guard bytes | Automatic planner calls before / after | Automatic custom uses before / after |
|---|---:|---:|---:|---:|---:|---:|
| None | 100 | 100 | 313,290 | 313,290 | 6 / 6 | 5 / 5 |
| First | 100 | 93 | 313,290 | 286,207 | 6 / 11 | 5 / 10 |
| Last | 100 | 93 | 313,290 | 286,207 | 6 / 6 | 5 / 5 |
| Alternating | 100 | 65 | 313,290 | 177,875 | 6 / 11 | 5 / 10 |
| All | 100 | 30 | 313,290 | 42,460 | 6 / 11 | 5 / 10 |

I/O matched across modes, host conditions and samples. Every block also
issued ten REST GETs. Every skipped scan still cost three object GETs
and 4,246 bytes. Forced generic planning built one plan per block and
forced custom built ten. PostgreSQL can build a generic candidate and
still execute a custom plan. Count actual uses separately.

## Timing

Milliseconds per ten executions including preparation, median (min–max).
Planner CPU covers the backend thread inside the planner hook chain.
The [meter](../../../../../src/test/lakehouse/fixtures/grouped-meter.c)
also records monotonic planner wall time and cached ExecutorRun wall
time. These spans exclude parsing, plan-cache lookup and executor
startup and teardown. Client time includes these costs. The separate
proof session, offline decision, result checks, counter reads and
DEALLOCATE are outside the client timer. A production decision would
need to pay its own proof and validation costs.

### Quieter repeat

| Plan | Conflicts | Original client | Guard client | Original planner CPU | Guard planner CPU |
|---|---|---:|---:|---:|---:|
| generic | None | 88.03 (85.48–88.76) | 85.76 (85.59–87.76) | 0.065 (0.061–0.065) | 0.061 (0.060–0.062) |
| generic | First | 84.96 (84.91–86.06) | 81.30 (79.92–81.98) | 0.062 (0.059–0.070) | 0.062 (0.061–0.078) |
| generic | Last | 85.63 (83.63–85.75) | 80.73 (79.95–84.09) | 0.060 (0.057–0.078) | 0.059 (0.058–0.063) |
| generic | Alternating | 85.30 (81.23–86.54) | 59.22 (57.19–60.40) | 0.057 (0.056–0.060) | 0.070 (0.061–0.086) |
| generic | All | 78.07 (78.04–81.47) | 32.08 (31.71–32.15) | 0.058 (0.048–0.068) | 0.065 (0.061–0.108) |
| custom | None | 86.61 (84.82–87.43) | 86.72 (86.37–88.82) | 0.729 (0.630–0.787) | 0.802 (0.770–0.817) |
| custom | First | 87.42 (86.16–87.87) | 81.56 (81.04–82.66) | 0.802 (0.758–0.864) | 0.730 (0.722–0.860) |
| custom | Last | 87.37 (86.79–87.88) | 86.93 (80.48–87.83) | 0.759 (0.716–0.802) | 0.854 (0.679–0.876) |
| custom | Alternating | 84.34 (83.40–86.83) | 60.77 (60.29–60.79) | 0.635 (0.591–0.812) | 0.598 (0.574–0.605) |
| custom | All | 82.12 (77.61–83.74) | 32.44 (32.07–32.46) | 0.647 (0.580–0.653) | 0.381 (0.346–0.409) |
| auto | None | 86.27 (85.15–87.58) | 87.38 (85.98–87.62) | 0.451 (0.429–0.459) | 0.415 (0.330–0.431) |
| auto | First | 87.06 (85.27–91.51) | 80.66 (80.09–83.68) | 0.405 (0.378–0.474) | 0.645 (0.621–0.760) |
| auto | Last | 87.61 (85.48–88.02) | 83.67 (82.12–86.04) | 0.502 (0.412–0.513) | 0.527 (0.488–0.540) |
| auto | Alternating | 84.15 (83.84–93.42) | 62.57 (59.89–64.17) | 0.450 (0.419–0.611) | 0.704 (0.617–1.065) |
| auto | All | 79.19 (79.11–80.19) | 32.50 (31.97–33.20) | 0.399 (0.383–0.462) | 0.404 (0.391–0.475) |

### First pass during concurrent builds

| Plan | Conflicts | Original client | Guard client | Original planner CPU | Guard planner CPU |
|---|---|---:|---:|---:|---:|
| generic | None | 660.32 (544.65–769.16) | 621.47 (476.21–645.04) | 0.129 (0.073–0.132) | 0.096 (0.081–0.113) |
| generic | First | 803.43 (689.71–815.08) | 653.71 (582.88–671.11) | 0.092 (0.086–0.111) | 0.075 (0.071–0.084) |
| generic | Last | 747.75 (641.01–773.93) | 691.10 (685.19–765.80) | 0.121 (0.087–0.136) | 0.119 (0.075–0.136) |
| generic | Alternating | 571.96 (563.91–632.15) | 341.04 (293.67–486.00) | 0.089 (0.077–0.118) | 0.072 (0.072–0.086) |
| generic | All | 693.44 (535.39–744.92) | 222.78 (220.92–352.47) | 0.074 (0.067–0.256) | 0.089 (0.067–0.105) |
| custom | None | 592.24 (590.23–778.61) | 622.05 (502.96–748.40) | 1.297 (1.229–1.352) | 1.240 (1.174–1.272) |
| custom | First | 611.93 (469.09–686.66) | 744.73 (580.59–756.37) | 1.255 (1.223–1.282) | 1.386 (1.309–1.413) |
| custom | Last | 662.23 (536.09–760.22) | 639.53 (600.39–839.91) | 1.291 (1.183–1.339) | 1.400 (1.389–1.588) |
| custom | Alternating | 639.92 (620.17–641.93) | 452.89 (388.65–515.10) | 1.240 (1.232–1.284) | 1.286 (1.187–1.365) |
| custom | All | 512.93 (464.30–756.04) | 223.25 (201.95–323.37) | 1.238 (1.219–1.309) | 1.100 (0.989–1.281) |
| auto | None | 550.71 (483.53–615.46) | 521.39 (475.78–627.89) | 0.692 (0.673–0.757) | 0.795 (0.759–0.797) |
| auto | First | 563.97 (467.28–581.87) | 544.51 (481.19–574.34) | 0.690 (0.684–0.789) | 1.205 (1.191–1.242) |
| auto | Last | 529.27 (500.61–588.71) | 517.42 (515.58–521.72) | 0.764 (0.733–0.772) | 0.712 (0.686–0.728) |
| auto | Alternating | 458.20 (437.67–518.20) | 385.63 (315.06–395.73) | 0.778 (0.722–0.903) | 1.122 (1.062–1.245) |
| auto | All | 451.28 (402.79–475.97) | 148.74 (137.64–202.09) | 0.710 (0.660–0.711) | 0.960 (0.921–0.987) |

## Scope and reproduction

The loaded pass took 54.044 s and the repeat 8.820 s, including setup,
proof and decline checks and both sessions, excluding server lifecycle.
The repeat had about 19% non-idle host CPU across the run including
the fixture. Background load was uncontrolled. Each pass recorded 908
catalog GETs, 7,971 object GETs, zero HEAD or LIST attempts and
24,159,330 object bytes on loopback. No cloud resources were launched.
No regional tariff, compute shape, storage or network billing profile
was specified. Spot, On-Demand and total dollars are unpriced.

Use the release FDW on a disposable stock PG19 Linux database with
`PGHOST` set to one absolute private socket directory, PG19 tools on
PATH and psycopg2 and PyArrow installed. The original run also used
the offline Rust example for the decision outside the timer. The two test modules are trusted local builds.
The measured FDW SHA-256 was
`7375d4369c90bc57b9caf7813d4502ce54b158f5760f29c37552b90f6fbab6f8`
on the isolated branch based on `11d8d43202fb`.

```sh
probe_dir=$(mktemp -d)
for module in grouped-proof grouped-meter; do
    cc -O2 -Wall -Werror -Wmissing-prototypes -fPIC -shared \
        -I"$(pg_config --includedir-server)" \
        "src/test/lakehouse/fixtures/$module.c" -o "$probe_dir/$module.so"
done
python3 scripts/perf/grouped_guard.py "$probe_dir/grouped-proof.so" "$probe_dir/grouped-meter.so"
```

The [runner](../../../../../scripts/perf/grouped_guard.py) emits one
TAP JSON diagnostic per pass. The receipt stores those objects under
`loaded` and `repeat`. The [offline checks](../../../../../scripts/perf/test_grouped_guard.py)
reconcile the counters, cache uses and sample counts without requiring
a latency win.

## Host boundary replay

On 27 December 2026 the guard decision moved to the PostgreSQL fixture.
The isolated release FDW based on `1779c72fafb` had SHA-256
`23af3e82d139184d7642fc4c937884ec26e06e813e76ca813ce5b404272c55b3`.
All 900 results matched native PostgreSQL. Every non-timing field in
the guard replay matched the archived repeat, including the counts
of requests, bytes, planner calls and plan uses. The whole local pass
took 8.018 s with the same scope and cost exclusions above. The 28
query-tree cases and 93 prepared executions also reproduced all
non-timing fields. This checks compatibility only. The timing tables
above retain their original measurements.

The shadow-only branch replayed the five controls again on 27 December
against a release FDW built on `5b5c1bf2dfe` without the experimental
pivot and arithmetic matcher patches. The binary SHA-256 was
`e0755c50b9cac7fc2586295dd3c3a2f64ad6c838a3379c6e4a7e9a4b2ececfa2`.
The capture, scope, query-tree, prepared and guard passes took 2.294,
1.129, 1.561, 2.181 and 8.072 seconds respectively. Every non-timing
field matched its archived receipt, using the repeat for the guard.
The same local cost exclusions apply. The comparison establishes that
the controls run independently of those patches.

## Untimed request attribution

27 December 2026 · [Object profiles](stock-grouped-requests.json) ·
[Runner](../../../../../scripts/perf/grouped_requests.py)

On the same shadow-only PG19 release binary and synthetic pin 501,
the one-time condition skipped every Parquet request for conflicting
parameters. All three metadata reads remained. The count below is per
execution in the local control. GET counts and body bytes exclude REST.

| Object | Full scan GETs | Full scan bytes | Skipped GETs | Skipped bytes |
|---|---:|---:|---:|---:|
| Metadata JSON | 1 | 1,655 | 1 | 1,655 |
| Avro manifest list | 1 | 1,086 | 1 | 1,086 |
| Avro data manifest | 1 | 1,505 | 1 | 1,505 |
| Parquet data | 7 | 27,083 | 0 | 0 |
| Total | 10 | 31,329 | 3 | 4,246 |

The ordinary serial FDW opens its session in
[BeginForeignScan](../../../../../src/backend/access/lakehouse/fdw_exec.c).
A zero-loop node can still incur startup work. Preserve access checks
and snapshot selection when evaluating any future delay to first demand.
The aggregate COUNT and parallel paths have separate open rules.

Use the disposable server and Python dependencies above and run
`python3 scripts/perf/grouped_requests.py`. The fixture tests both
recorded and dynamic statistics with reuse off and statement reuse.
Within each setting run forced generic, forced custom and automatic
planning with and without the synthetic condition. Use separate fresh
prepared statements for plain EXPLAIN and actual execution so one does
not advance the other's plan counters. Alternate conflict and agreement
three times in that order. Collect the plan of the actual execution with
auto_explain. Check all 144 result multisets against native PostgreSQL.
No new extension module, timing comparison or cost claim is needed.

Each profile maps a class to [GET count, response body bytes]. A case
stores six profile indices per arm and the actual loops and output rows
for executions. Recorded plain EXPLAIN issued no origin requests. With
dynamic statistics the first plain EXPLAIN in this ordered run also read
the three metadata objects. Later dynamic plans could still contact the
catalog. Cache state was shared within the run. Neither the difference
between successive calls nor a separate EXPLAIN identifies a particular
execution's planning cost. Keep catalog, object and consumer counts
separate. These whole-statement counters cannot populate v1 physical
pass costs without independent attribution.
