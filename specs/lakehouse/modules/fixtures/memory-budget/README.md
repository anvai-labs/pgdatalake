# Memory budget receipts · 2026-12-15

Receipts of the memory plan's instrumentation slice (module 21a, "Memory
budget"). Each is one run of `scripts/perf/memory_budget/run.py`: a private
preloaded cluster from the build's `tmp_install` inside a `systemd-run --user
--scope` cgroup, a workload, and what the kernel and the processes reported.
They are instrumentation checks on a shared box, not performance claims: the
box was not quiet and no timing here compares anything.

| Receipt | Workload | Server settings | What it shows |
|---|---|---|---|
| [probe-managed.json](probe-managed.json) ([complete output](probe-managed.stdout)) | `instance_cache_probe.py --managed` (loopback origin, 12 files, cold and warm passes, 14 step lines) | `lakehouse.instance_cache_memory=512kB`, publisher off | cgroup peak 95.1 MiB; at the end 58.3 MiB page cache (36.2 MiB of it shared buffers), 7.6 MiB anonymous and 3.0 MiB kernel; PSS after the workload: postmaster 21.5 MiB, seven background processes 20.2 MiB, owner 6.2 MiB, 47.8 MiB in all with no backend alive; per-step counters from each step's own session |

Reading a receipt: `cg_summary` and `cg` are the kernel's cgroup numbers
(`memory_peak`, `anon`, `file`, `shmem`, `kernel`, CPU) over a series that
ends with a synchronous final sample taken while the scope was still live.
The cgroup's `file` includes `shmem`, so those two overlap. `pss` is one
snapshot per second of every process under the postmaster by role, taken on a
separate slow pass after the workload (`pss_phase`), never beside a timing.
The workload's complete output stays beside the receipt
(`probe-managed.stdout`: one JSON step line per scan, each carrying that
backend's `lakehouse.cache_memory_stats()` under `memory`); the receipt keeps
its tail and its exit code.

The step lines show the duplication the review described: the block cache
releases the same 4,437 bytes at every statement's end (the handle's scope)
while the metadata store holds the same 4,437 bytes for the backend's life
and serves a validated copy on every later scan (`long_session_after`: 31,059
bytes served and copied out over seven scans). The counters belong to the
backend that ran the step: a fresh session's first scan
(`fresh_session_first_scan`) fills its store and serves nothing, and its line
shows exactly that, none of the long session's figures beside it.

To reproduce (an installed build and a systemd user session; nothing else
needs to be running):

    python3 scripts/perf/memory_budget/run.py --pg build/tmp_install/usr/local/pgsql \
        --label m0-probe --set lakehouse.instance_cache_memory_kb=512kB --pss-seconds 3 \
        --output specs/lakehouse/modules/fixtures/memory-budget/probe-managed.json \
        -- python3 scripts/perf/instance_cache_probe.py --managed

`test_memory_budget.py` in the same directory pins the harness (counter
parsing, process roles, the run-directory claim and the teardown that
follows it, the sampler's order, the probe's two-session control); with
`LH_MEMORY_BUDGET_PG=<pgsql dir>` it also starts real clusters for the
failure paths. `LH_MEMORY_BUDGET_PORT` moves the harness's port.

## M2a · serial admission controls

Run from the repository root with the fork installed, a systemd user
session with cgroup v2 CPU and memory controllers, psycopg2 and the
Python dependencies of the parallel fixture. Use a fresh output path.
For performance qualification take the rig lock on a quiet host.

    flock -n "$HOME/lh-rig/.rig.lock" python3 scripts/perf/memory_budget/matrix.py \
        --pg build/tmp_install/usr/local/pgsql --output /tmp/m2-new \
        --clients 1 4 8 16 --repetitions 2 --warm-waves 3 --slo-ms 1000

Each launch uses a fresh preloaded cluster and one loopback catalog and
object store. All launches read the same 12 Parquet files of 40,000 rows,
one table UUID and snapshot. The output retains the corpus and hashes,
per-launch M0 receipts, settings, raw wave samples in the adjacent
`.stdout` files and a final `summary.json`. Each launch records its elapsed time
and exit status in `launches.jsonl`, including a failed run. Each completed
wave and cache snapshot survives a later SQL or control failure in the
workload output. Only a complete matrix produces the summary.
The baseline bypasses admission.
The enabled arm uses the M1 demand path, including its restrictions on
prefetch and coalescing. This measures the combined effect of switching
M1 on. It cannot isolate the cost of ledger operations.

* Cold means the first wave on new clients after ANALYZE in a separate
  session with the instance cache off. Setup can leave grants pending
  reconciliation. Concurrent misses can coalesce or hit a peer's fill.
* Warm waves retain the clients. Reconnect replaces them all before the
  next full scan. LIMIT 1 then uses the replacement clients. PostgreSQL
  Gather workers are disabled. A final denial and retry run outside the
  measured waves.
* Latency runs from execute through fetch. Quantiles use nearest rank over
  individual queries within a phase and launch. Since 2026-12-17 p95 and
  p99 are reported only from 100 or more queries per phase
  ([RULES §10](../../../RULES.md#10-cloud-and-runtime-evidence)); the
  documented command yields at most 48, so new runs report the median only. Throughput divides the
  query count by the sum of first-start to last-finish wave intervals.
  A one-second illustrative threshold counts timely results. The short
  samples cannot establish a tail SLO. Cluster CPU covers each wave,
  including background work. The full launch interval includes initdb,
  setup, checks and shutdown.
* Storage counters cover whole, range, stream and HEAD operations reported
  by the reader. They exclude catalog requests and cannot price transport
  retries. The origin runs outside the PostgreSQL cgroup. No cloud price,
  deployment shape, provider billing trace, network or storage cost inputs
  were supplied. No dollar or sustained capacity claim follows.

### Shared-host functional run · 2026-12-16

The 16 private launches below ran at low scheduling priority during other
host work, without reserving the rig. Use them to check accounting and
answers only. They predate the extra client setting checks, removal of
inherited PGOPTIONS and PSQL overrides and per-wave output on failure.
Subsequent live tests covered those changes. The installed fork has the backend sources of `e914d6a233c`.
The immutable input was snapshot 501 of table
`b91591dc-d78e-4761-b2e8-cc3ca4ac3d44`. The SHA-256 digests were

| Input | SHA-256 |
|---|---|
| postgres | `54e02438b879ba4825ecf8f2970ed560ebfbab6baecde6b59e7f348025daa3b9` |
| lakehouse.so | `7761c9b29fddcac61cd75d454304ffbfc97c0eb16f46479190e7471d81387a5b` |
| corpus | `ad0e35337602ef37a798d4f4ca6cda1b310655519f152857bda980d9eaa8bf8a` |

The cold columns count storage operations across the first wave. The peak
covers the PostgreSQL cgroup. Seconds cover each complete launch.

| Trial | Clients | Admission | Seconds | Peak MiB | Cold requests | Cold bytes |
|---|---|---|---:|---:|---:|---:|
| 1 | 1 | baseline | 4.424 | 62.4 | 32 | 2891750 |
| 1 | 1 | budget | 4.714 | 62.7 | 87 | 3087314 |
| 1 | 4 | baseline | 4.377 | 125.7 | 112 | 8075021 |
| 1 | 4 | budget | 4.511 | 126.0 | 318 | 11751454 |
| 1 | 8 | baseline | 9.993 | 191.1 | 176 | 7940256 |
| 1 | 8 | budget | 10.032 | 182.9 | 519 | 20973626 |
| 1 | 16 | baseline | 16.368 | 258.5 | 300 | 8644551 |
| 1 | 16 | budget | 14.115 | 236.6 | 584 | 17192230 |
| 2 | 1 | budget | 4.015 | 62.4 | 87 | 3087314 |
| 2 | 1 | baseline | 3.911 | 63.2 | 32 | 2891750 |
| 2 | 4 | budget | 4.665 | 124.7 | 290 | 10498213 |
| 2 | 4 | baseline | 4.350 | 126.4 | 110 | 7435056 |
| 2 | 8 | budget | 9.707 | 192.5 | 456 | 16924108 |
| 2 | 8 | baseline | 10.024 | 195.8 | 181 | 9077529 |
| 2 | 16 | budget | 15.033 | 243.2 | 618 | 19028365 |
| 2 | 16 | baseline | 14.751 | 264.4 | 308 | 9574065 |

All 696 measured queries passed their answer checks. Every launch rejected
a warm scan on revocation, returned the expected result on retry and stopped
without a sampled OOM event. At both cache snapshots each backend accounted
for 3,974 bytes of metadata on average, or 63,584 bytes total at 16 clients.
Warm and reconnect scans each averaged 15 storage requests per query in
every launch. Response bytes averaged 15 warm and 3,986 after reconnect.

Cold requests increased with admission in all eight pairs. A separate
one-client control used the same corpus, limits, binary and workload with
one warm wave. Each row used a fresh cluster. Only the settings listed
changed relative to baseline. All five passed their result and revocation
checks. Time covers the workload only. The diagnostic did not capture
whole launch intervals, so it cannot support cost comparisons.

| Settings | Workload seconds | Cold requests | Cold bytes |
|---|---:|---:|---:|
| Baseline | 1.784 | 32 | 2891750 |
| `read_coalescing=off` | 1.817 | 32 | 3067893 |
| `read_window_growth=off` | 1.943 | 87 | 2891750 |
| Both off and `range_prefetch_concurrency=1` | 1.950 | 87 | 2891750 |
| `memory_budget=on` | 2.042 | 87 | 3087314 |

Disabling growth alone reproduced the cold request count but left a
195,564-byte gap to the budgeted path. Test bounded window growth first,
with credit held for all overlapping buffers. Trace the additional bytes
separately. Repeat on a quiet host with controlled origin latency,
disjoint hot sets and owner service timings before considering defaults.

## Protected reads

The [paired canary](protected-reads-20261230.md) reports fresh-session heap and managed reads under narrow and broad policies.
The [repeat comparison](protected-reuse-20261230.md) pairs each first
read with a second statement on the same backend.
