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
        --label m0-probe --set lakehouse.instance_cache_memory=512kB --pss-seconds 3 \
        --output specs/lakehouse/modules/fixtures/memory-budget/probe-managed.json \
        -- python3 scripts/perf/instance_cache_probe.py --managed

`test_memory_budget.py` in the same directory pins the harness (counter
parsing, process roles, the run-directory claim and the teardown that
follows it, the sampler's order, the probe's two-session control); with
`LH_MEMORY_BUDGET_PG=<pgsql dir>` it also starts real clusters for the
failure paths. `LH_MEMORY_BUDGET_PORT` moves the harness's port.
