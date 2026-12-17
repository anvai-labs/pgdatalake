# Anvai Lake I/O layering, Arrow contract and partition transforms

**2026-12-17 · Proposed decision.** Keep Anvai Lake I/O a governed table
I/O kernel, not a query engine. Add an optional **Frame** layer above the
Reader and Writer for partition-local transformations and actions, in the
Spark `mapInArrow` and `foreachPartition` model. Every host can use it:
embedded Rust, Python, ProximaDB and pgdatalake. Leave joins, grouped
aggregation, sorting, windows and shuffle with the host engine. This
amends [06g](06g-arrow-transforms.md) and refines the delivery order of
[06e](06e-lake-io-transition.md) and [06f](06f-portable-planning.md).
No default, package or consumer pin changes.

## How the hosts use the Reader today

Observed at ProximaDB develop `f528e1788` and pgdatalake `5b4588d7017`.

```text
 ProximaDB native SQL (opt-in qualification, feature native-sql-tiles)

 PGWire SQL ─▶ DataFusion: parse, bind, coerce, optimize, physical template
                    │      (EnsureRequirements, CombinePartialFinalAggregate)
                    ▼
              native_tiles: inspect the whole template, admit or decline
                    │      native join, reduce, order, window operators
                    │      evaluate DataFusion PhysicalExpr and accumulators
                    ▼
              BoundInput::scan ─▶ AnvaiReaderScan (ExecutionOperator)
                    ▼
              Anvai Reader: pin, field IDs, deletes, grants, ranges, Arrow
```

| Responsibility | Supplied by | Evidence |
| --- | --- | --- |
| SQL text, binding, type coercion, logical and physical optimization | DataFusion | `native_tiles/mod.rs` imports DataFusion's physical optimizer rules |
| Expression and aggregate evaluation inside native operators | DataFusion `PhysicalExpr` and accumulators | `native_tiles/join.rs`, `reduce.rs`, `average.rs` |
| Join, reduce, order and window operators | ProximaDB native (about 7.7k lines) | `src/datafusion/native_tiles/` |
| Governed pinned scan producing visible Arrow batches | Anvai Reader | `integrations/anvai-reader`, pinned by revision with host features off |
| Python DataFrame (select, filter, join, aggregate) | DataFusion, materialized by `collect` or `to_arrow` | `crates/binding/proximadb-embedded/src/python_dataframe.rs` |
| `mapInArrow`, `foreach`, `foreachPartition` | Nobody | No implementation in either repository |

### What may be claimed

* **Claim:** Anvai Lake I/O is an independent native **reader**. It has no
  DataFusion, PostgreSQL or Python dependency in its Reader profile.
  It produces pinned, delete-applied, authorized Arrow batches.
* **Do not claim:** an independent native **engine**. Without DataFusion,
  neither Anvai nor ProximaDB's native operators can parse SQL, bind and
  coerce expressions, optimize, or evaluate most expressions and
  aggregates. ProximaDB's native operators replace DataFusion's execution
  of selected operators. They still depend on its frontend and its
  expression runtime.

### What DataFusion supplies that Anvai lacks

| Capability | DataFusion | Anvai today | Needed for a standalone Frame? |
| --- | --- | --- | --- |
| SQL parser and binder | Yes | No | No. SQL stays with each host. |
| Lazy DataFrame and logical plan | Yes | No | **Yes, a closed narrow subset** (F3) |
| Expression typing, coercion and evaluation | Yes, about 300 functions | Typed predicate evidence for pruning only ([02g](02g-predicate-evidence.md)) | **Yes, a declared subset** (F4) |
| Optimizer (pushdown, pruning, join order) | Yes | File and row-group pruning, range planning | Pushdown into the scan only (F4) |
| Join, aggregate, sort, window | Yes, with spill | Join build and integer aggregate experiments ([01k](01k-execution-decision.md)) | **No.** Delegate to the host engine. |
| Repartition and exchange | Single process; distributed through Ballista | No | No. Hosts own distribution. |
| Memory pool and spill manager | `MemoryPool`, `DiskManager` | #381 ledger in PostgreSQL, retained-batch accounting | **Yes, as a host port** (F5) |
| Partition streams on a runtime | `execute_stream_partitioned` on Tokio | Pull iterator and synchronous callback | **Yes** (F1, F6) |
| Python UDF batch transforms | Scalar, aggregate and window UDFs | Synchronous callback per batch | **Yes, with declared schema and isolation** (F7) |
| Partition actions with attempt and idempotency semantics | No | No | **Yes** (F8) |
| Governed pins, per-pull grant checks, generation evidence | No | Yes | Keep. This is the differentiator. |

## Why put the Frame in Anvai Lake I/O

Partition-local work needs exactly the facts the Reader already owns:
the pin, the disjoint tile coverage, the delete-applied visible rows,
the retained Arrow memory, the live grant and cancellation. Re-implementing
`foreachPartition` in each host would duplicate attempt identity, coverage
and retention rules four times. Every host benefits differently:

| Host | Uses from the Frame | Never uses |
| --- | --- | --- |
| Embedded Rust | Narrow pipelines, partition runner, Writer sink | Python isolation |
| Python and Airflow | Lazy Frame, `map_batches`, `map_partitions`, `foreach_partition`, `__arrow_c_stream__` export to Polars, DuckDB, pandas and DataFusion | Distributed scheduling |
| ProximaDB | Frame fragments per scan unit run inside its executors. DataFusion or native operators consume the output for wide operators. Its Python DataFrame gains streaming actions. | The Frame's local runner when ProximaDB schedules |
| pgdatalake | Typed filter and projection kernels on visible rows when equivalence is proven. Writer partitions for export and COW. | Python callbacks, any reader thread calling back into a backend |

## Decision

```mermaid
flowchart TB
  subgraph H["Hosts: SQL, permissions, scheduling, wide operators, commit"]
    PG["pgdatalake FDW / TableAM"]
    PX["ProximaDB: DataFusion + native operators, executors"]
    PY["Python / Airflow"]
    RS["Embedded Rust"]
  end
  subgraph B["Bindings"]
    CAPI["C ABI"]
    PYB["Python: Frame + __arrow_c_stream__"]
  end
  subgraph F["anvai-lake-frame (optional)"]
    FR["Frame: scan, filter, project, map, limit, write, actions"]
    RUN["local partition runner (host Spawn)"]
  end
  subgraph C["Components"]
    R["Reader"]
    W["Writer"]
    CP["commit preparation"]
  end
  subgraph T["Table, format and cache"]
    TI["Iceberg table protocol"]
    FM["Parquet, Puffin, Avro codecs"]
    CA["validated range cache"]
  end
  subgraph K["Contracts and ports (no I/O, no Arrow major in the wire)"]
    CT["pins, ScanUnit, receipts, refusals, capabilities, expression subset"]
    PT["Authority, Admission, Cancel, ObjectIo, Spawn, Meter"]
  end
  PG --> CAPI --> R
  PY --> PYB --> FR
  RS --> FR
  PX --> FR
  PX --> R
  FR --> R
  FR --> W
  FR --> RUN
  R --> TI --> FM
  R --> CA
  W --> FM
  CP --> TI
  R --> PT
  W --> PT
  CA --> PT
  TI --> CT
  FR --> CT
```

1. **Layers.** Contracts and ports, then pure planning and codecs, then
   table protocol and cache, then Reader, Writer and commit preparation,
   then Frame, then bindings. Dependencies point downward only. Reader and
   Writer never import each other. The Frame imports both and is optional,
   so a Python job can still install the Reader alone.
2. **Ports, not policies.** The host supplies authority, admission,
   cancellation, object I/O, threads and metering. Anvai ships reference
   implementations for embedded use. pgdatalake implements them over its
   DSM ledger and interrupt rules. ProximaDB adapts them to its runtime.
3. **The Frame is narrow.** Operators keep one input partition and one
   output partition. Wide operators produce a handoff, never an
   implementation: the host receives a stream or a scan unit set.
4. **No scheduler of distributed work.** The local partition runner runs
   independent partitions on threads the host supplies. It has no
   exchange, retry policy or placement. This preserves the 06e and 01k
   rule against a new scheduler and exchange.

## Foundational items

Deliver in this order. Each item lists the failure its first test exercises.

| # | Item | Layer | First failure to exercise |
| --- | --- | --- | --- |
| F1 | **Arrow contract.** Rust API follows the Arrow major of ProximaDB's DataFusion pin, today 60. Arrow C Stream is the normative boundary between binaries and languages. Python exports `__arrow_c_stream__` from a pull stream. | Contracts, bindings | A consumer on another Arrow major links two `arrow` versions and passes a batch across them. Require the C Stream path. Drop the stream mid-batch and check retention. |
| F2 | **ScanUnit.** Serializable, versioned partition: pin, ordered tile interval, projection by field ID, predicate evidence, stable partition ID. No credentials or cache keys. Promote the proposed [01g descriptor](01k-execution-decision.md). | Contracts | A unit replayed under a revoked grant, a changed pin or an overlapping interval. Refuse before I/O. |
| F3 | **Frame plan.** Closed operator set: scan, filter, project, cast, limit, map, write, foreach. Version the plan encoding. Unknown required operators refuse. | Frame | A limit pushed across an inexact filter or a cardinality-changing map. |
| F4 | **Expression subset.** Extend the 02g typed predicate model into evaluable filter and projection expressions over Arrow compute kernels. Each expression declares exactness and SQL NULL semantics. Translations to DataFusion `Expr`, PostgreSQL quals and ProximaDB `LogicalNode` are one-way and tested against vectors. Do not create a separate IR. | Contracts, Frame | Decimal overflow, timestamp zones, collation and three-valued logic differ from the host. Decline before reading. |
| F5 | **Admission port with evictable consumers.** Reservation grow and shrink, spill request, and a storage share that can be evicted when execution needs it, after the [unified memory budget](21a-instance-ranges.md#memory-budget--2026-12-15). Reader-produced buffers carry their reservation through Arrow's buffer `claim` or a custom allocation, so the last reference releases the charge. | Ports | A retained slice outlives its scan. The cache borrows execution memory and must return it under pressure. |
| F6 | **Runtime and cancellation port.** No internal thread pool. Decode on the caller or on a host `Spawn`. Async I/O through the host runtime. A blocking adapter for PostgreSQL and Python. | Ports | Nested Tokio runtime. A backend callback on a helper thread. Cancellation while a fill is in flight. |
| F7 | **Batch transforms.** `map_batches` and `map_partitions` with a declared output schema, byte and batch credits, and two isolation modes: in-process for trusted code, subprocess pool over Arrow IPC in shared memory otherwise. | Frame, bindings | Wrong output type, unbounded retention in a callback, abandoned iterator, failure after partial output. |
| F8 | **Partition actions.** `foreach` and `foreach_partition` run once per partition attempt, including empty partitions. Distinguish attempt ID from a stable sink idempotency key. No automatic retry for arbitrary effects. | Frame | Lost acknowledgment, duplicate attempt, fenced commit, under [07](../07-transactions.md). |
| F9 | **Writer sink.** Each partition writes immutable files and returns receipts. Commit preparation turns receipts into a protocol change. The host performs the conditional commit, following Spark's data writer and batch commit split. | Writer, commit preparation | Commit fails after files exist. Partial output must stay invisible through the old pin. |
| F10 | **Execution evidence.** Report which operators ran in the Frame, which were handed to the host, and any decline. Never count a host fallback as a native run, matching ProximaDB [ADR-101](https://github.com/anvai-labs/proximaDB/blob/develop/docs/12-design/adr/ADR-101-native-plan-evidence.adoc). | Frame | A declined native operator silently executed elsewhere. |

F1, F2 and F5 constrain every later crate boundary. Freeze their designs
before extracting the Reader crate. Implementation of F5 may follow.

## ProximaDB composition

```text
 driver (ProximaDB coordinator)
   SQL or DataFrame ─▶ DataFusion / LogicalNode ─▶ wide plan
   narrow prefix per input ─▶ Frame fragment + ScanUnits
        │ assign units (ProximaDB or commercial scheduler)
        ▼
 ┌ executor process, one per machine ───────────────────────────┐
 │ one Admission implementation: hard total, soft shares         │
 │   execution reservations   │  Anvai range and metadata cache   │
 │ morsel threads run Frame fragments over Reader tiles           │
 │ output batches ─▶ native or DataFusion wide operators          │
 └──────────── Arrow IPC / Flight exchange (ProximaDB) ──────────┘
```

The Frame fragment replaces nothing in ProximaDB's planner. It moves the
narrow prefix next to the governed scan, so pushdowns and partition
actions behave the same in Python, PostgreSQL and ProximaDB.

## Revised delivery order

This refines the [06e stages](06e-lake-io-transition.md#delivery-order).
Letters there remain valid.

| Group | Deliverable | Depends on | Exit |
| --- | --- | --- | --- |
| 1 | This spec, 06e and 06g amendments, the embedded benchmark specification, and ProximaDB ADR proposals below | None | Reviewed decisions for F1, F2, F5 |
| 2 | Baselines before refactoring: Python against DuckDB ([06f](06f-portable-planning.md#embedded-demonstration-contract)), the PostgreSQL SF10 rig, the ProximaDB native path. Record build size and compile time of the Reader profile. | None | Retained samples and build hashes |
| 3 | Contracts crate: pins, refusals, capabilities, ScanUnit, expression subset vectors. `anvai-io-plan` already exists. | 1 | Compile-fail checks forbid host, Arrow-major or I/O dependencies |
| 4 | Ports: Admission (with the PostgreSQL ledger from #381 as one implementation), Authority, Cancel, ObjectIo, Spawn, Meter | 1, 3 | Three hosts implement each port they use |
| 5 | Reader and Writer crates, Writer separated from commit preparation, compatibility re-exports in pgdatalake-core | 3, 4 | Separate locked graphs per host, 02d oracle on each |
| 6 | Frame crate F3, F4, F7, F8, F10, local runner, Python Frame | 5 | Spark-semantics vectors below, against PyIceberg plus Arrow |
| 7 | Performance comparison before and after extraction, kept as a CI ratchet | 2, 5, 6 | No regression beyond noise on matched inputs |
| 8 | Versioned artifacts, Arrow-major matrix, C ABI and qualification of all consumers ([06a](06a-release-contract.md)) | 7 | Release gate |
| 9 | Dedicated `anvai-lake-io` repository | 8, plus evidence of an independent release cadence, licence and name clearance | Frozen single tree, identical fixtures |

### Frame acceptance vectors

Run each in Python, embedded Rust and the ProximaDB adapter on the same
pinned input with deletes. Compare with PyIceberg plus Arrow.

* `map_batches` that returns zero, one and many batches per input,
  including empty input with the declared schema.
* `map_partitions` over disjoint tiles: union equals the oracle with
  multiplicity and NULLs. No tile appears twice.
* `foreach_partition` on an empty partition is invoked once.
* Grant revoked while a callback holds a batch: terminal error, no
  partial action acknowledged as complete.
* Limit after an inexact filter returns exactly the host-filtered rows.
* Writer sink failure after two of four partitions wrote files: nothing
  visible through the previous pin, receipts reconcilable.

## ProximaDB ADR and TD proposals

Filed separately in ProximaDB under its convention. Listed here for review.

| Existing decision | Conflict with this direction | Proposed change |
| --- | --- | --- |
| ADR-039 engine seam returns `ExecutionPipelineResult { rows: Vec<RelationalRow> }` | Materializes rows at the seam. Streaming Arrow and partition actions cannot pass through it. | Amend: the seam returns the `BatchStream` already defined in `proximadb-execution-contracts`. Rows become an adapter for PGWire. |
| `proximadb-iceberg-engine` and `pinned_iceberg.rs` beside the Anvai Reader | Two pinned Iceberg read implementations. 06e requires one per operation. | New TD: converge pinned reads on Anvai or record the split. ProximaDB keeps its writer and metadata spine (ADR-098, ADR-099). |
| ADR-054 non-goal "no distributed MPP now" and the Ballista blueprint | Ballista distributes DataFusion plans, not native operators or Frame fragments | New ADR choosing the distributed substrate later on evidence. Now require partition-aware operators and serializable ScanUnits. |
| ADR-054 §3.4 scan leaf reuses `SplitReader` | The Anvai adapter implements `ExecutionOperator` directly, one partition per run | Expose Anvai tiles through `split_parallel` so the morsel scheduler spreads decode. |
| ADR-073 coalescing, ADR-085 warm tier, ADR-100 request meter | Overlap Anvai read windows, disk tier and request meter | Record one owner per policy, or make the ProximaDB implementation an Anvai port. |
| `proximadb-memory-pool` is an object pool | No byte budget shared by execution and caches | Implement the F5 Admission port in ProximaDB. |

## Co-design across repositories

Four repositories implement this direction. Each decision has one owner.
Consumers record adoption in their own decision system and link back to
the owning text at a fixed commit.

```text
            pgdatalake (public)                  owner of Lake I/O contracts
   specs 00, 06a, 06e–06h, fixtures, vectors     Reader, Writer, Frame source
        │ revision + file digests                PostgreSQL host
        ├──────────────────────────────┐
        ▼                              ▼
 ProximaDB (Apache-2.0)          anvailake (private operator)
 ADR-102 adoption, TD-LAKEIO-*   core-contract.lock.json, integration.md
 engine host: planner, native    PostgreSQL reader pool: placement,
 operators, executors, exchange  tenancy, rollout, billing, receipts
        │ OSS crates + adapter pin     │
        ▼                              │
 anvaiops (commercial SaaS)            │
 ADR 82, TD-P1, TD-P2                  │
 multi-node coordinator, hosted        │
 Frame jobs, AOU metering, tenancy     │
        │                              │
        └──── run the same vectors ────┘ ─▶ receipts cite revision + digest
```

| Step | Rule |
| --- | --- |
| Decide | Contract semantics change only in pgdatalake specs, under the [change protocol](00-integration-contracts.md#change-protocol). A consumer ADR can adopt, restrict or decline a contract. It cannot redefine one. |
| Lock | When a contract here is accepted, add its file and vectors to anvailake's `core-contract.lock.json`. ProximaDB's adapter pins the same revision and checks the same digests. anvaiops consumes Lake I/O only through ProximaDB's pinned crates and records that revision with each image. A consumer never depends on text outside its lock. |
| Verify | Each host runs the shared vectors against its own build and records revision, digests, lock graph and binary digest. A receipt from one host never qualifies another. |
| Reconcile | A consumer decision that conflicts with a contract opens a pgdatalake spec change, not a local workaround. Record the conflict in the consumer's register until resolved. |
| Retire | A superseded contract stays readable until every lock has moved. Remove it only after the last consumer advances. |

### Decision register · 2026-12-17

anvailake operates the PostgreSQL product. anvaiops is the commercial
service around ProximaDB and owns its multi-node coordination
(ProximaDB ADR-084 D2).

| Decision | Owner | ProximaDB | anvailake | anvaiops | Status |
| --- | --- | --- | --- | --- | --- |
| Reader is a native reader, not an engine | 06h | ADR-102 D1 | positioning claims | ADR 82 §6, capability `planned` | Proposed |
| Crate layers and host ports | 06h, 06e | ADR-102 D2 | none until a hosted profile | ADR 82 §1, commercial crates depend on OSS crates only | Proposed |
| Arrow contract F1 | 06h | ADR-102 D3, TD-LAKEIO-2 | image provenance records Arrow major | executor images inherit ProximaDB provenance | Proposed |
| ScanUnit F2 | 06h, 01k | ADR-102 D4 | reader pool consumes, never mints | ADR 82 §2, TD-P1: coordinator consumes, never mints | Proposed |
| Admission port F5 | 06h, 21a | TD-LAKEIO-4 | reader capacity maps to the port | ADR 82 §4: executor pods size from one budget | Proposed |
| Frame F3, F7, F8 | 06h, 06g | TD-LAKEIO-5 | none | ADR 82 §5, TD-P2: hosted profile metered in AOU | Proposed |
| One pinned Iceberg read path | 06e | TD-LAKEIO-1 | none | none | Proposed |
| Distribution substrate | ProximaDB | ADR-102 D5 (deferred) | none | ADR 82 §3: substrate-neutral, Ballista a disabled candidate | Open |
| Cache, coalescing and meter owners | 23, 02c, 02e | TD-LAKEIO-3 | none | none | Proposed |

## Alternatives considered

| Option | Result |
| --- | --- |
| Keep transforms in each host (the earlier 06g step 3 and 4 placement) | Rejected. Four copies of attempt, coverage and retention rules. |
| Put DataFusion inside Anvai and expose its DataFrame | Rejected. Every Python job pays for a full engine, the DataFusion version locks all consumers, and per-pull authority would cross DataFusion's scheduler. |
| Build a full engine in Anvai with joins and aggregation | Rejected now. The [06g engine test](06g-arrow-transforms.md#when-would-a-separate-engine-be-justified) still applies. |
| Run the Frame as a node service | Deferred. Requires the [06e](06e-lake-io-transition.md#deployment-experiments) overlap measurements. |
| Optional narrow Frame above Reader and Writer, wide operators delegated | **Chosen.** |

## Superseded

None. Amendments to 06g are recorded in its own Superseded section.
