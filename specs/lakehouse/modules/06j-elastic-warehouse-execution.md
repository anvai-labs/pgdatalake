# Elastic warehouse execution: cache scope, affinity routing and the process boundary

*(2026-12-22: no new work starts on this track until the owner names it, and the R2 release train passing its gate is the occasion to ask. Pull requests open on that date land under their own gates. [Frozen tracks](../12-roadmap.md#frozen-tracks))*

**2026-12-17 · Proposed decision.** An elastic warehouse on object storage
is decided by where its cache lives and how work reaches it, not by whether
a node executes in processes or threads. pgdatalake hosts would reach the
elastic, serverless product shape with a warm floor of cache-holding
readers, burst readers that accept cold reads, and routing of scan work to
the reader that holds its bytes. Processes against threads stays a
per-node decision, settled by the measurements below.

This module is normative for PostgreSQL hosts once adopted, and records
what anvailake and anvaiops would implement through the
[06i ports](06i-lake-compute-topology.md#ports-a-commercial-service-implements).
It builds on [06i](06i-lake-compute-topology.md), [21a](21a-instance-ranges.md)
and [06h](06h-lake-io-frame.md) F2, F5 and F6. It proposes two amendments
under [RULES §7](../RULES.md#7-spec-amendment-process), each taking effect
only when the owning module adopts it: a member class in 06i's Stateless
pool port (Decision 3), and placing a decoded-batch cache under the 21a
ledger, which 06h F5 today keeps outside the cap (Decision 6).

## What the evidence says

The research behind this module read the database-architecture
literature, PostgreSQL and DuckDB sources, published cloud-warehouse
designs, serverless-analytics papers and the container runtimes' own
documentation. Four findings carry the decision.

1. **We found no study that isolates the process model.** No
   peer-reviewed work we found runs one DBMS with processes and then with
   threads ([Hellerstein, Stonebraker and Hamilton](https://dsf.berkeley.edu/papers/fntdb07-architecture.pdf)
   compare the models qualitatively). The shared buffer pool is shared
   memory in every model, and the measured scaling limits, static work
   division against scheduling of small work units and NUMA placement,
   apply to both ([Leis et al., morsel-driven parallelism](https://db.in.tum.de/~leis/papers/morsels.pdf)).
2. **Warehouses keep the cache at node lifetime and route work to it.**
   Snowflake caches files on each worker node's memory and SSD, assigns
   files to nodes by consistent hashing with lazy refill, and reports
   60–80% hit rates with a cache near 0.1% of the data
   ([NSDI 2020](https://www.usenix.org/system/files/nsdi20-paper-vuppalapati.pdf)).
   Redshift rehydrates ranked blocks onto new compute
   ([SIGMOD 2022](https://www.cs.cmu.edu/~15721-f24/papers/Redshift_Revinvented.pdf)).
   The cache outlives queries in both; neither paper turns on whether a
   node's executor runs as one process or several.
3. **Per-query functions lose to a warm floor at volume.** Starling, a
   function-based engine, is cheapest only when queries arrive more than
   about 30 s (against systems reading object storage) to 60 s (against
   locally loaded systems) apart ([Starling](https://arxiv.org/pdf/1911.11727)).
   Lambada names sporadic use as the fit and a "very limited cache between
   invocations" ([Lambada](https://arxiv.org/pdf/1912.00937)). Production
   elasticity keeps a warm floor and bursts above it
   ([Redshift intelligent scaling](https://cdn.amazon.science/64/da/6f7ad2174272ae22a20f6058baca/intelligent-scaling-in-amazon-redshift.pdf)).
4. **Containers shrink the isolation dividend of processes.** By default
   (`singleProcessOOMKill: false`) the kubelet sets `memory.oom.group` on
   each container's cgroup, so one OOM kills every process in the container
   ([Kubernetes](https://kubernetes.io/blog/2026/10/06/kubernetes-cgroups-v2-shift/)).
   PostgreSQL typically ends every session and reinitializes shared memory
   after any backend is killed ([PostgreSQL](https://www.postgresql.org/docs/current/kernel-resources.html)).
   Shared memory is charged to the cgroup that creates it
   ([cgroup v2](https://docs.kernel.org/admin-guide/cgroup-v2.html)).
   ECS on Fargate does not support `sharedMemorySize`
   ([ECS LinuxParameters](https://docs.aws.amazon.com/AmazonECS/latest/APIReference/API_LinuxParameters.html))
   and offers no instance store: a task has 20–200 GiB of ephemeral
   storage ([Fargate task storage](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/fargate-task-storage.html))
   plus at most one new EBS volume, deleted when the task exits by default
   ([ECS EBS volumes](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/ebs-volumes.html)).
   Whether ECS on EC2 group-kills on OOM is not documented; the
   measurements below include it.

PostgreSQL's process model remains a compatibility boundary: its executor,
memory contexts, error handling and catalogs are not thread-safe, and no
threaded PostgreSQL has been committed. pg_duckdb dispatches every call
into PostgreSQL to the backend's main thread
([CONTRIBUTING](https://github.com/duckdb/pg_duckdb/blob/main/CONTRIBUTING.md));
before its [PR #1155](https://github.com/duckdb/pg_duckdb/pull/1155), its
Postgres scans called PostgreSQL directly from worker threads.
06m's rule, that only the backend main thread touches PostgreSQL APIs, is
the boundary this module keeps.

## The engine today

* **Instance cache.** One background worker per instance owns every
  retained byte in its own heap. Backends receive a hit as a copy over a
  private local socket. Named DSM segments hold coordination and the
  advertised socket, the opt-in admission ledger and admission counters;
  none holds payload ([21a](21a-instance-ranges.md)). The cache is
  therefore already a per-instance process with socket transfer, and its
  payload does not live in `/dev/shm`.
* **Disk tier.** Segments on local mounts are re-indexed on start, so warm
  data survives a restart within one cluster
  ([21a, Disk tier on mounts](21a-instance-ranges.md#disk-tier-on-mounts--2026-12-15)).
* **Memory.** The memory budget is an opt-in prototype:
  `lakehouse.memory_budget` is off by default, the cap covers tracked
  allocations only (decoder scratch, Arrow and FFI batches, executor
  memory and allocator retention stay outside), and ratios and borrowing
  are still to be decided ([21a, Memory budget](21a-instance-ranges.md#memory-budget--2026-12-15), 06h F5).
* **Runtime.** The Reader has no internal thread pool. Until the 06h F6
  runtime port exists it drives a process-wide current-thread runtime on
  the calling thread, so there is no per-core pool in each process.
* **Parallelism.** Parallel workers in one instance claim tasks from a
  shared counter and exit after their assignment. ScanUnits (06h F2) and
  fan-out executors with host-certified coverage (06i) are specified. The
  contracts crate holds the ScanUnit record and its checks (2026-12-22).
  No host mints or executes one yet.

## Seams

Each seam is a place where the product shape crosses a contract. Status:
**Built** means in code; **Specified** means in a Proposed module, not
built; **Missing** means no module holds it; **Refine** means a module
holds it but this module changes it; **Gated** means another module's
gates decide it; **Deferred** means decided after a named measurement.

| # | Seam | Status | Where | What remains |
| --- | --- | --- | --- | --- |
| 1 | Host-minted ScanUnits with stable partition IDs | Specified | 06h F2 | The record is in code. Mint and execute units; seam 7 depends on it. |
| 2 | Stateless published readers and fan-out executors | Specified | 06i Roles | Readers hold only S3 and S4 state (06i). |
| 3 | Stateless pool with a warm floor; wake and admission | Specified | 06i ports | Member classes and affinity (seams 7, 8). |
| 4 | A memory total with refusal before the limit | Built as an opt-in prototype | 21a Memory budget, 06h F5 | Enable on holders; check against the container (seam 9). |
| 5 | Disk tier that survives restart | Built | 21a Disk tier | Confirm on container storage (seam 10). |
| 6 | Threads only where no PostgreSQL code runs | Specified | 06m Safety gates, 06h F6 | Refine the experiment (seam 11). |
| 7 | Cache-affinity routing across readers | **Missing** | none | Routing key, ring and membership input. |
| 8 | Cache-holding and cold reader classes | **Missing** | none | A class in the stateless pool port. |
| 9 | Container-derived memory totals | **Missing** | 21a sizes from settings | Check totals against `memory.max`. |
| 10 | Platform check of shared memory and local storage | **Missing** | none | Entrypoint check before the postmaster starts. |
| 11 | Process, thread and reader-service arms | Refine | 06m Experiment | Add a per-node service arm and container metrics. |
| 12 | Decoded-batch cache above the byte cache | Refine | 06h F5 (retained batches outside the cap) | Admit only under the ledger and on measured reuse. |
| 13 | Shared cache tier across nodes | Deferred | none | Decide after seam 7 is measured. |
| 14 | Exchange between executors | Gated | 01k gates, ProximaDB ADR-103 | No change. |

## Decision

1. **Product shape.** A pgdatalake warehouse scales by a warm floor of
   cache-holding published readers plus burst readers, with scan work
   routed to the reader that holds its bytes. Per-query functions are not
   a PostgreSQL host shape: a function invocation has no instance cache
   owner to reuse, and a backend is not function-shaped.
2. **Affinity routing (seam 7).** The routing key is a projection of 21a's
   object identity: storage authority, bucket and full object key, and
   optionally the table UUID. The declared length and strong validator stay
   outside the key, as they stay outside 21a's ID. Hits remain scoped by
   21a's full hierarchy, so affinity raises locality only among reads under
   one authorization scope (database, role, server, mapping and catalog
   path for PostgreSQL), and a different mapping still starts cold. The
   ring is kept per reader definition (06i) over the pool's current
   membership generation, by rendezvous or consistent hashing with lazy
   refill. Affinity chooses a reader, never what that reader may read.
   A ScanUnit routes by the first object of its tile interval in the
   authorized inventory order (06h F2). The minting host should cut units
   per affinity group (whole files, or runs of files on one holder) so a
   unit maps to one holder; the resize measurement reports the hit rate of
   mixed units.
3. **Reader classes (seam 8; proposed amendment to 06i).** The stateless
   pool port would gain a class per member: `holder` (local NVMe or a
   sized volume, in the affinity ring, with `lakehouse.memory_budget` on)
   and `cold` (no retained cache, never in the ring). The warm floor is made
   of holders; burst capacity may be cold. On ECS and EKS, the warm floor
   prefers EC2-backed capacity with instance storage. A Fargate task with
   an attached EBS volume meets the holder definition, but the volume is
   new and empty at task start, so a replacement holder starts cold; the
   start-cost measurement decides whether Fargate holders join the floor.
   Cold readers may run on Fargate. Until 06i adopts this, the port's liveness-only guarantee
   stands.
4. **Container-derived totals (seam 9).** A holder starts only if its
   configured cache totals plus a declared reserve for untracked memory
   fit inside the container's `memory.max`; otherwise the image entrypoint
   or the operator refuses to start it. The extension only logs the
   applied totals against `memory.max` at start and never refuses there,
   because a preloaded library must not fail the postmaster. A cold
   reader starts after the same comparison.
5. **Platform check (seam 10).** `dynamic_shared_memory_type` is fixed at
   postmaster start, so the image entrypoint or the operator checks the
   size of `/dev/shm` before starting PostgreSQL. Where it cannot hold the
   parallel-query segments a plan may need, the entrypoint selects `sysv`,
   which does not use `/dev/shm`, or caps parallel workers. `mmap` is not
   preferred: PostgreSQL advises against it in production because the
   operating system may write modified pages back to disk repeatedly
   ([PostgreSQL](https://www.postgresql.org/docs/current/runtime-config-resource.html#GUC-DYNAMIC-SHARED-MEMORY-TYPE)).
   The lakehouse DSM segments share the same limit; the cache payload does
   not.
6. **Process boundary (seams 6, 11, 12; proposed amendment to 06h F5).**
   The executor stays in PostgreSQL processes. Rust helper threads stay
   behind the proposed admission gates in 06m, which initially allow no extra
   CPU helpers under Gather, and never touch PostgreSQL APIs. A
   decoded-batch cache, if built, would be admitted under the 21a ledger
   and only after a measured intra-statement reuse ratio justifies it,
   because parallel workers exit after their assignment and a per-worker
   cache starts cold on every statement. Until 06h F5 and 21a adopt this,
   retained Reader batches stay outside the cap as F5 says.
7. **Failure domain.** The container is the failure unit. A host retries
   an unfinished ScanUnit as 06h F2 allows, replaying the same unit within
   its epoch or minting a new unit under a new attempt epoch, and the host
   still certifies exactly-once coverage (06i, 01k). With Decision 4 in
   force, a holder's tracked cache memory cannot by itself push the
   container past `memory.max`. Untracked memory is not enforced: the
   declared reserve is an estimate checked at start, so untracked use can
   still OOM-kill a holder (the blast-radius measurement covers it).

## Measurements that settle the open choices

Each arm keeps the [RULES §10](../RULES.md#10-cloud-and-runtime-evidence)
sample caps and reports a §10.1 cost receipt. Rows on ECS, EKS or Fargate
are live-provider evidence on a named deployment profile. The first two
rows decide whether the per-node scan and cache layer stays inside each
backend or moves to one per-node reader service.

| Question | Measurement |
| --- | --- |
| Does the process model cost this engine throughput? | [06m's experiment](06m-scan-helpers.md#factor-the-comparison), plus a per-node reader-service arm: same Rust scan path and plans for PostgreSQL workers, one backend with helpers, and one service process per node returning Arrow batches. Record context switches, dTLB misses and `cpu.stat` `throttled_usec`. |
| What does a shared hit cost? | 200 KiB range hits through today's socket copy, through a shared mapping and from a process heap, at 1, 4 and 16 concurrent readers. |
| Does a decoded-batch cache earn its memory? | Intra-statement reuse ratio of decoded batches in workers against leaders on the SF10 set. |
| How far does hit rate drop on resize? | Hit rate per minute across N→N+1 and N→N−1 holders with lazy refill, including units spanning several holders. |
| What does a new reader cost to start? | Time to ready, catalog, manifest and footer fetch, and data fill, on Fargate (ephemeral and attached EBS) and on EC2 with instance storage. |
| What is the blast radius? | An induced OOM in one backend on ECS on EC2, on Fargate and on EKS: processes killed, cache tiers surviving, disk-tier re-index time. |
| Can parallel query run within Fargate's `/dev/shm`? | `/dev/shm` size per platform version; parallel hash join under `posix` and `sysv`. |

## Decision register

| Decision | Owner | pgdatalake | ProximaDB (mapping) | anvailake | anvaiops (candidate) | Status |
| --- | --- | --- | --- | --- | --- | --- |
| Warm floor plus burst; no per-query functions for PostgreSQL hosts | 06j | none | ADR-103 D6/D11 warm worker pool | sizes the floor | would size the floor | Proposed |
| Affinity routing by a projection of 21a identity | 06j | key and host routing | would key on ScanUnit objects | implements in wake and admission | would implement in its coordinator | Proposed |
| Holder and cold reader classes | 06i on adoption | none | none | implements in the stateless pool | would implement | Proposed amendment |
| Container-derived totals and shared-memory check, refused by the entrypoint | 06j | start-time log | own runtime | entrypoint and limits | own runtime | Proposed |
| Executor stays in processes; helpers behind 06m gates | [06m](06m-scan-helpers.md) | 06m gates | own threads | none | none | Proposed |
| Decoded-batch cache only under the ledger | 06h F5, 21a on adoption | 21a ledger | none | none | none | Proposed amendment |
| Shared cache tier across nodes | 06j | deferred | deferred | deferred | deferred | Deferred |
