# Elastic warehouse execution: cache scope, affinity routing and the process boundary

**2026-12-17 · Proposed decision.** An elastic warehouse on object storage
is decided by where its cache lives and how work reaches it, not by whether
a node executes in processes or threads. pgdatalake hosts reach the
elastic, serverless product shape with a warm floor of cache-holding
readers, burst readers that accept cold reads, and routing of ScanUnits to
the reader that holds their bytes. Processes against threads stays a
per-node decision, settled by the measurements below.

This module is normative for PostgreSQL hosts and records what anvailake
and anvaiops would implement through the [06i ports](06i-lake-compute-topology.md#ports-a-commercial-service-implements).
It refines [06i](06i-lake-compute-topology.md), [21a](21a-instance-ranges.md)
and [06h](06h-lake-io-frame.md) F2, F5 and F6. It amends no contract.

## What the evidence says

The research behind this module read the database-architecture
literature, PostgreSQL and DuckDB sources, published cloud-warehouse
designs, serverless-analytics papers and the container runtimes' own
documentation. Four findings carry the decision.

1. **No study isolates the process model.** No peer-reviewed work runs
   one DBMS with processes and then with threads. The shared buffer pool
   is shared memory in every model, and the measured limits apply to both:
   writes to shared cache lines, static work division against
   [morsel scheduling](https://db.in.tum.de/~leis/papers/morsels.pdf),
   NUMA placement, memory bandwidth and virtual-memory churn
   ([Hellerstein, Stonebraker and Hamilton](https://dsf.berkeley.edu/papers/fntdb07-architecture.pdf)).
2. **Warehouses keep the cache at node lifetime and route work to it.**
   Snowflake caches files on each node's memory and SSD, assigns files to
   nodes by consistent hashing with lazy refill, and reaches 60–80% hit
   rates with a cache near 0.1% of the data
   ([NSDI 2020](https://www.usenix.org/system/files/nsdi20-paper-vuppalapati.pdf)).
   Redshift rehydrates ranked blocks
   ([SIGMOD 2022](https://www.cs.cmu.edu/~15721-f24/papers/Redshift_Revinvented.pdf)).
   ClickHouse Cloud adds a distributed cache tier; BigQuery keeps no
   worker cache and relies on a shuffle tier. Snowflake and Redshift both
   run processes at warehouse scale.
3. **Per-query functions lose to a warm floor at volume.** Function-based
   engines have no cache across invocations and are cheaper only when
   queries arrive more than about 30–60 s apart
   ([Starling](https://arxiv.org/pdf/1911.11727),
   [Lambada](https://arxiv.org/pdf/1912.00937)). Production elasticity
   keeps a warm floor and bursts above it
   ([Redshift intelligent scaling](https://cdn.amazon.science/64/da/6f7ad2174272ae22a20f6058baca/intelligent-scaling-in-amazon-redshift.pdf)).
4. **Containers remove the isolation dividend of processes.** On cgroup v2
   the kubelet sets `memory.oom.group`, so one OOM kills every process in
   the container ([Kubernetes](https://kubernetes.io/blog/2026/10/06/kubernetes-cgroups-v2-shift/)),
   and PostgreSQL reinitializes shared memory and ends every session after
   any backend crash ([PostgreSQL](https://www.postgresql.org/docs/current/kernel-resources.html)).
   The container is the failure domain whatever the worker model. Shared
   memory is charged to the cgroup that creates it
   ([cgroup v2](https://docs.kernel.org/admin-guide/cgroup-v2.html)).
   Fargate cannot size `/dev/shm` and offers no instance-store NVMe;
   neither orchestrator has a cache-affinity primitive.

PostgreSQL's process model remains a compatibility boundary: its executor,
memory contexts, error handling and catalogs are not thread-safe, and no
threaded PostgreSQL has been committed. pg_duckdb confines every DuckDB
call back into PostgreSQL to the main thread for the same reason. The rule
already in 21a, that only the backend main thread touches PostgreSQL APIs,
is the boundary this module keeps.

## The engine today

* **Instance cache.** One background worker per instance owns every
  retained byte in its own heap. Backends receive a hit as a copy over a
  private local socket; a named DSM segment holds only the admission ledger
  and the advertised socket ([21a](21a-instance-ranges.md)). The cache is
  therefore already a per-instance process with socket transfer. The
  payload does not live in `/dev/shm`.
* **Disk tier.** Segments on local mounts are re-indexed on start, so warm
  data survives a restart within one cluster
  ([21a, Disk tier on mounts](21a-instance-ranges.md#disk-tier-on-mounts--2026-12-15)).
* **Memory.** One hard total per medium with soft ratios and borrowing;
  an authoritative DSM grant table with per-process identity; refusal with
  SQLSTATE 53400 ([21a, Memory budget](21a-instance-ranges.md#memory-budget--2026-12-15)).
* **Runtime.** The Reader has no internal thread pool and runs a
  process-wide current-thread runtime until the 06h F6 runtime port
  exists, so each process adds one runtime thread, not one per core.
* **Topology.** One fenced writer per placement unit, stateless published
  readers, physical standbys and fan-out executors over host-minted
  ScanUnits ([06i](06i-lake-compute-topology.md), [06h](06h-lake-io-frame.md) F2).

## Seams

Each seam is a place where the product shape crosses a contract. Status
says whether the specifications already hold it.

| # | Seam | Status | Where | What remains |
| --- | --- | --- | --- | --- |
| 1 | Host-minted ScanUnits with stable partition IDs | Present | 06h F2 | Use the unit's object identity as the affinity key (seam 7). |
| 2 | Stateless published readers and fan-out executors | Present | 06i Roles | None for routing; readers hold cache, not state. |
| 3 | Stateless pool with a warm floor; wake and admission | Present | 06i ports | Refine: pool classes and affinity (seams 7, 8). |
| 4 | One memory total per medium, refusal before the limit | Present, measuring | 21a Memory budget, 06h F5 | Refine: derive totals from the container limit (seam 9). |
| 5 | Disk tier that survives restart | Present | 21a Disk tier | Confirm on ephemeral container storage (seam 10). |
| 6 | Threads only where no PostgreSQL code runs | Present | 21a Safety gates, 06h F6 | Refine the experiment (seam 11). |
| 7 | Cache-affinity routing across readers | **Missing** | none | Define the routing key, ring and membership input. |
| 8 | Cache-holding and cold-tolerant reader classes | **Missing** | none | Name the classes in the stateless pool port. |
| 9 | Container-derived memory totals | **Missing** | 21a sizes from settings | Derive or check totals against `memory.max`. |
| 10 | Platform probe for shared memory and local storage | **Missing** | none | Refuse or adapt at start on platforms that cannot size `/dev/shm`. |
| 11 | Process, thread and reader-service arms | Refine | 21a Experiment | Add a per-node service arm and container metrics. |
| 12 | Decoded-batch cache above the byte cache | Refine | none specified | Admit only under the ledger and on measured reuse. |
| 13 | Shared cache tier across nodes | Deferred | none | Decide after seam 7 is measured. |
| 14 | Exchange between executors | Gated | 01k gates, ProximaDB ADR-103 | No change. |

## Decision

1. **Product shape.** A pgdatalake warehouse scales by a warm floor of
   cache-holding published readers plus burst readers, with ScanUnits
   routed to the reader that holds their bytes. Per-query functions are
   not a PostgreSQL host shape: a backend is not function-shaped and has
   no cache across invocations.
2. **Affinity routing (seam 7).** The routing key is the object identity
   that 21a already uses for cached ranges (table location, data file and
   its strong validator), never a credential-derived value. The host maps
   each ScanUnit's files to readers by rendezvous or consistent hashing
   over the pool's current membership generation, refills lazily from
   object storage, and keeps authorization with the host: affinity chooses
   a reader, never what that reader may read. A unit spanning several
   files routes by its first file in manifest order.
3. **Reader classes (seam 8).** The stateless pool port gains a class per
   member: `holder` (local NVMe or a sized volume, joins the affinity ring)
   and `cold` (no retained cache, served from object storage, never in
   the ring). The warm floor is made of holders; burst capacity may be
   cold. On ECS and EKS, holders run on EC2-backed capacity with instance
   storage; cold readers may run on Fargate.
4. **Container-derived totals (seam 9).** At start, a host that finds a
   cgroup memory limit checks that the configured cache totals plus a
   declared backend reserve fit inside it, and logs the applied totals
   against `memory.max`. The default refusal behaviour of 21a is
   unchanged.
5. **Platform probe (seam 10).** At start a host records the size of
   `/dev/shm`, the configured `dynamic_shared_memory_type` and the
   capacity of each cache mount. When `/dev/shm` cannot hold the parallel
   query segments a plan may need, the host either selects a
   file-backed implementation or caps parallel workers, and says which in
   the log. The instance cache payload is unaffected.
6. **Process boundary (seams 6, 11, 12).** The executor stays in
   PostgreSQL processes. Rust helper threads remain bounded, counted
   against one query and host budget, and never touch PostgreSQL APIs. A
   decoded-batch cache is admitted only inside the ledger and only after a
   measured intra-statement reuse ratio justifies it, because parallel
   workers exit after their assignment and a per-worker cache starts cold
   on every statement.
7. **Failure domain.** The container is the failure unit. Readers are
   stateless and a host retries an unfinished ScanUnit on another reader.
   Admission refuses before the container limit, so a healthy reader is
   never OOM-killed by its own cache.

## Measurements that settle the open choices

Each arm keeps the [RULES §10](../RULES.md#10-cloud-and-runtime-evidence)
sample caps. The first two decide whether the per-node scan and cache layer
stays inside each backend or moves to one per-node reader service.

| Question | Measurement |
| --- | --- |
| Does the process model cost this engine throughput? | 21a's experiment, plus a per-node reader-service arm: same Rust scan path and plans for PostgreSQL workers, one backend with helpers, and one service process per node returning Arrow batches. Record context switches, dTLB misses and `cpu.stat` `throttled_usec`. |
| What does a shared hit cost? | 200 KiB range hits through today's socket copy, through a shared mapping and from a process heap, at 1, 4 and 16 concurrent readers. |
| Does a decoded-batch cache earn its memory? | Intra-statement reuse ratio of decoded batches in workers against leaders on the SF10 set. |
| How far does hit rate drop on resize? | Hit rate per minute across N→N+1 and N→N−1 holders with lazy refill. |
| What does a new reader cost to start? | Time to ready, catalog, manifest and footer fetch, and data fill, on Fargate and on EC2. |
| What is the blast radius? | An induced OOM in one backend on ECS EC2 and on Fargate: processes killed, cache tiers surviving, disk-tier re-index time. |
| Can parallel query run on Fargate's `/dev/shm`? | `/dev/shm` size per platform version; parallel hash join under `posix`, `mmap` and `sysv`. |

## Decision register

| Decision | Owner | pgdatalake | ProximaDB (mapping) | anvailake | anvaiops (candidate) | Status |
| --- | --- | --- | --- | --- | --- | --- |
| Warm floor plus burst; no per-query functions for PostgreSQL hosts | 06j | none | ADR-103 D6/D11 warm worker pool | sizes the floor | would size the floor | Proposed |
| Affinity routing by object identity | 06j | key and host routing | would key on ScanUnit files | implements in wake and admission | would implement in its coordinator | Proposed |
| Holder and cold reader classes | 06j | none | none | implements in the stateless pool | would implement | Proposed |
| Container-derived totals and platform probe | 06j | start-time checks | own runtime | configures limits | own runtime | Proposed |
| Executor stays in processes; helpers bounded | 21a, 06j | 21a gates | ProximaDB threads | none | none | Proposed |
| Decoded-batch cache only under the ledger | 06j | 21a ledger | 06h F5 | none | none | Proposed |
| Shared cache tier across nodes | 06j | deferred | deferred | deferred | deferred | Deferred |
