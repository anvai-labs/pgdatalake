# Scan participant limits · 2026-12-13 UTC

On PostgreSQL 20devel with assertions and the preloaded lakehouse module,
run the FDW and managed parallel fixture budget checks against the same
six-file geometry (40,000 synthetic Parquet rows per file). Start each
disposable postmaster under `taskset` with the indicated number of logical
CPUs and set `LAKEHOUSE_TEST_VCPUS` to that number. Use an otherwise
default PostgreSQL configuration with at least six available workers.
The test lowers the PostgreSQL parallel planning costs and size thresholds.
The measured quantity is workers launched for an eligible scan.

| Affinity | Default | Automatic | Setting 2 |
|---:|---:|---:|---:|
| 1 | 0 | 0 | 0 |
| 2 | 0 | 0 | 0 |
| 3 | 1 | 1 | 1 |
| 4 | 2 | 2 | 1 |
| 5 | 3 | 3 | 1 |
| 8 | 3 | 6 | 1 |

Both paths matched each row. In every run planned and launched counts
agreed and the query matched the serial result. The leader is additional.
Setting 1 suppressed the parallel path even with PostgreSQL configured
for two workers. PostgreSQL zero kept automatic mode serial. The unchanged
preloaded fork rejected the new setting with 42602. Removing the extra CPU
reservation would change the four-CPU expectation to three workers.

Full FDW and managed parallel fixtures passed on the eight-CPU fork, as
did FDW on stock PostgreSQL 19. The explicit four-worker FDW case still
launched four. The core workspace passed formatting, strict Clippy and
531 tests with one manual ignore. These checks establish planning and
results. They do not measure latency, concurrent throughput or cgroup
quota enforcement.

On a two-CPU fork an explicit PostgreSQL limit of four previously
launched four workers. It now launches zero. On three CPUs, a Parallel
Append over two scans previously launched two workers under a budget of
two participants. The execution now uses at most one worker. The full
eight-CPU fixtures also ran a cached parallel statement under the serial
setting with zero worker launches and unchanged results after RESET.
The explicit four-worker control requests five participants including
the leader and requires at least six CPUs for all four to launch.

Both complete fixture entry points ran with affinities of 1, 2, 3, 4,
8 and 16 CPUs. On 1–3 CPUs the budget and result checks ran first, then
the fixtures skipped cases requiring two launched workers. At 16 CPUs
both faces planned and launched 3 workers by default and 1 with a
setting of 2. Automatic mode planned 8 and launched 7. The default
cluster had eight worker slots and an active logical replication launcher.
The earlier fixture printed only the planned count. The corrected
fixture reports both EXPLAIN fields independently. A CPU budget
is a ceiling. Launches can fall short when other queries need workers.

The client and database can run under different CPU limits. With the
client on eight CPUs and the database on two, the fixture previously
expected a Gather from a serial plan. Both scan fixtures now check the
server plan before the multi-worker cases. They passed with 2 server
and 8 client CPUs, then 8 server and 2 client CPUs. Calibrated runs still
assert the independent CPU formula. The complete 1, 2, 3, 4, 8 and 16
CPU sweep and the stock eight-CPU FDW check passed after this change.

CI runs a standalone Rust CPU probe on the host that starts both
postmasters. The calibrated fixture rejects a serial-only planner on
a parallel-capable runner even if the server probe reports zero workers.
Before and after RESET the cached plan must have the same worker count.
On isolated 3–8 CPU hosts both executions must launch the expected
workers. The lowered setting in between must launch none. Forcing serial
plans or keeping the cached statement serial after RESET previously
passed. The new CI probe and checks passed the affinity matrix, both
client/server mismatches and stock FDW.
