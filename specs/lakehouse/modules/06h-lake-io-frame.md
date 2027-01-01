# Anvai Lake I/O layering, Arrow contract and partition transforms

**2026-12-28 · Reader Groups 3–5 resumed.** Follow the
[roadmap](../12-roadmap.md#frozen-tracks) and the
[Reader tracker](06e-lake-io-transition.md#reader-delivery-tracker).
The [scan ledger](06o-portable-advice.md) governs planning.
Python and ProximaDB adapter changes remain deferred.

**2026-12-17 · Proposed decision.** Keep Anvai Lake I/O a governed table
I/O kernel, not a query engine. Add an optional **Frame** layer above the
Reader and Writer for partition-local transformations and actions, after
the model of Spark's `mapInArrow` and `foreachPartition`. Every host can
use it: embedded Rust, Python, ProximaDB and pgdatalake. Leave joins,
grouped aggregation, sorting, windows, shuffle and any scheduler with the
host. This amends [06g](06g-arrow-transforms.md),
[01k](01k-execution-decision.md), [06a](06a-release-contract.md),
[06e](06e-lake-io-transition.md) and [00](00-integration-contracts.md),
and refines the 06e delivery order.
No default, package or consumer pin changes.

## How the hosts use the Reader today

Observed at ProximaDB develop `f528e1788` and pgdatalake `5b4588d7017`.

```text
 ProximaDB native SQL: opt-in qualification, feature native-sql-tiles,
 a separate Cargo workspace; no deployment setting routes queries to it

 PGWire SQL ─▶ DataFusion: parse, bind, coerce, optimize, physical template
                    │      (EnsureRequirements, CombinePartialFinalAggregate)
                    ▼
              native_tiles: inspect the whole template, admit or decline
                    │      one partition, its own pull scheduler
                    │      native join, reduce, order, window operators
                    │      evaluate DataFusion PhysicalExpr and accumulators
                    ▼
              BoundInput::scan ─▶ AnvaiReaderScan (ExecutionOperator)
                    ▼
              Anvai Reader: pin, field IDs, deletes, grants, ranges, Arrow
```

| Responsibility | Supplied by | Evidence |
| --- | --- | --- |
| SQL text, binding, type coercion, logical and physical optimization | DataFusion | `native_tiles/mod.rs` imports DataFusion's physical optimizer rules and sets one target partition |
| Expression and aggregate evaluation inside native operators | DataFusion `PhysicalExpr` and accumulators | `native_tiles/join.rs`, `reduce.rs`, `average.rs` |
| Join, reduce, order and window operators | ProximaDB native; the `native_tiles` directory is about 6k lines excluding tests | `src/datafusion/native_tiles/` |
| Governed pinned scan producing visible Arrow batches | Anvai Reader | `integrations/anvai-reader` at pgdatalake `4e6670fd3c3`, host features off |
| Pinned Iceberg reads on the default server | ProximaDB's own reader | `crates/storage/proximadb-iceberg-engine`, `engine_adapters/pinned_iceberg.rs` |
| Python DataFrame (select, filter, join, aggregate) | DataFusion, materialized by `collect` or `to_arrow` | `crates/binding/proximadb-embedded/src/python_dataframe.rs` |
| `mapInArrow`, `foreach`, `foreachPartition` | Nobody | No implementation in either repository |

### What may be claimed

* **Claim:** Anvai Lake I/O is an independent native **reader**. It has no
  DataFusion, PostgreSQL or Python dependency in its Reader profile.
  It produces pinned, delete-applied, authorized Arrow batches.
* **Do not claim:** an independent native **engine**. On the published
  path above, neither Anvai nor ProximaDB's `native_tiles` operators can
  parse SQL, bind and coerce expressions, optimize, or evaluate most
  expressions and aggregates without DataFusion. ProximaDB's separate
  Volcano floor (ADR-039) runs without DataFusion but does not serve this
  path. Passing the Frame vectors below does not change this claim.

### What DataFusion supplies that Anvai lacks

| Capability | DataFusion | Anvai today | Needed for a standalone Frame? |
| --- | --- | --- | --- |
| SQL parser and binder | Yes | No | No. SQL stays with each host. |
| Lazy DataFrame and logical plan | Yes | No | **Yes, a closed narrow subset** (F3) |
| Expression typing, coercion and evaluation | Yes, a large built-in function library | Typed predicate evidence for pruning only ([02g](02g-predicate-evidence.md)) | **Yes, a declared subset** (F4) |
| Optimizer (pushdown, pruning, join order) | Yes | File and row-group pruning, range planning | Pushdown into the scan only (F4) |
| Join, aggregate, sort, window | Yes, with spill | Join build and integer aggregate experiments ([01k](01k-execution-decision.md)) | **No.** Delegate to the host engine. |
| Repartition and exchange | Single process; distributed through Ballista | No | No. Hosts own distribution. |
| Memory pool and spill manager | `MemoryPool`, `DiskManager` | `ReaderAdmission` ([02d](02d-embedded-published-reader.md#host-admission-for-recorded-reads--2026-12-14)), the [21a ledger](21a-instance-ranges.md#memory-budget--2026-12-15) in PostgreSQL | **Port shape only** (F5). Policy stays in 21a. |
| Partition streams on a runtime | `execute_stream_partitioned` on Tokio | Pull iterator and synchronous callback | **Yes** (F1, F6) |
| Batch transforms over user functions | Scalar, aggregate and window UDFs | Synchronous callback per batch | **Yes, with declared schema and isolation** (F7) |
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
| Embedded Rust | Narrow pipelines, `run_partition`, Writer sink | Python isolation |
| Python and Airflow | Lazy Frame, `map_batches`, `map_partitions`, `foreach_partition`, an Arrow C stream export read directly by Polars, DuckDB and DataFusion, and by pandas through pyarrow | Distributed scheduling |
| ProximaDB | Frame fragments run per ScanUnit inside its own executor. DataFusion or native operators consume the output for wide operators. Its Python DataFrame gains streaming actions. | Any Frame scheduling |
| pgdatalake | Typed filter and projection kernels on visible rows when equivalence is proven. ScanUnits for parallel published reads (01k split tickets). Writer partitions for export and COW. | Python callbacks, any reader thread calling back into a backend |

## Decision

```mermaid
flowchart TB
  subgraph H["Hosts"]
    PG["pgdatalake FDW / TableAM"]
    PX["ProximaDB: DataFusion + native operators"]
    PY["Python / Airflow"]
    RS["Embedded Rust"]
  end
  subgraph B["Bindings"]
    CAPI["C ABI"]
    PYB["Python: Frame + Arrow C stream export"]
  end
  subgraph F["anvai-lake-frame (optional)"]
    FR["Frame: scan, filter, project, cast, map, limit, write, actions"]
    RP["run_partition: one ScanUnit on the caller's thread"]
  end
  subgraph C["Components"]
    R["Reader"]
    W["Writer: data-file sink"]
    CP["commit preparation"]
  end
  subgraph T["Table protocol and cache"]
    TI["Iceberg table protocol"]
    CA["validated range cache"]
  end
  subgraph P["Pure planning and codecs"]
    FM["Parquet, Puffin, Avro codecs"]
    PL["pure planning: anvai-io-plan"]
  end
  subgraph K["Contracts and ports"]
    CT["pins, ScanUnit, receipts, refusals, capabilities, expression subset"]
    PT["Authority, Admission, Cancel, ObjectIo, Spawn, Meter; Isolate for the Frame"]
  end
  PG --> CAPI --> R
  CAPI --> CP
  CAPI --> FR
  CAPI --> W
  PY --> PYB --> FR
  PYB --> R
  RS --> FR
  RS --> R
  PX --> CP
  RS --> CP
  FR --> PT
  PX --> FR
  PX --> R
  FR --> R
  FR --> W
  FR --> RP
  R --> TI --> FM
  R --> CA
  W --> FM
  CP --> TI
  R --> PL
  R --> PT
  W --> PT
  CA --> PT
  TI --> CT
  FR --> CT
```

1. **Layers.** Hosts own SQL, permissions, scheduling, wide operators
   and commit. From the bottom: contracts and ports, which do no I/O and
   keep the Arrow major out of the wire; then pure planning and codecs;
   then table protocol and cache; then Reader, Writer and commit
   preparation; then Frame; then bindings. Dependencies point downward
   only. Reader and Writer never import each other. The Frame imports
   both and is optional, so a Python job can still install the Reader
   alone.
2. **Ports, not policies.** The host supplies authority, admission,
   cancellation, object I/O, threads, process isolation and metering.
   Anvai ships reference implementations for embedded use. pgdatalake
   implements them over its DSM ledger and interrupt rules. ProximaDB
   adapts them to its runtime.
3. **Port threading contract.** Every port implementation is `Send` and
   `Sync`, never waits for capacity, and refuses with a typed error when
   it cannot answer. Bounded I/O with a timeout is allowed. Any `Spawn`
   thread may call it. A port whose owner is bound to one thread answers
   helper-thread calls only from state that thread published (a grant
   generation snapshot, a cancellation token), or refuses. The PostgreSQL
   implementations never call backend functions from a helper thread, so
   PostgreSQL Authority and Cancel answer helpers from published state.
   The Python binding releases the GIL around `run_partition`, and a
   Python Authority is consulted only on the caller thread. The PostgreSQL Admission
   implementation reserves credit from the 21a ledger on the backend
   thread, then sub-allocates it to helper threads with atomics and
   refuses when that credit runs out. Helper threads never talk to the
   ledger owner, which keeps 21a's rule of at most one abandoned request
   per backend.
4. **The Frame is narrow.** Operators keep one input partition and one
   output partition. Wide operators produce a handoff, never an
   implementation: the host receives a stream or a ScanUnit set.
5. **No scheduler.** The Frame runs one ScanUnit at a time on the
   caller's thread through `run_partition`. The Python binding drains
   units serially in ScanUnit order. Hosts own any parallel
   loop, placement, retry and exchange. A parallel local runner remains
   deferred under [01k](01k-execution-decision.md) until a measured gap
   survives its comparisons.

### Reader attachments and Arrow delivery

**2026-12-28 · Architecture decision.** Keep one Anvai Lake I/O Reader.
Select the storage implementation behind its ports independently of
the language that consumes the batches. A Python application using
object storage should be able to run without a directory backend.
This decision specifies the boundary for a future build. It leaves
the implementation freeze and the delivery order below in force.

```text
Host    grants, enrolled routes, exact input, projection, budgets
                             |
Reader  validate binding and pin, plan tasks, decode, apply deletes
          |                                           |
          +-- ObjectIo                           visible batches
               +-- OS files (local or mounted)        |
               +-- object APIs             Rust / Python / SQL adapter
```

**Attachment.** The host supplies authority, credentials and the
approved resolver. Bind the storage backend once for that open.
Follow the [read backend contract][io06h] for local files, remote
filesystems and object stores. Keep OS calls in the backend.
Share field mapping, physical pruning, range selection, decoding
and delete handling. Preserve table visibility on every route. A backend
cannot pick another route on failure. Preserve the host's residuals,
transaction visibility, path ranking and scheduling.

For example, the Linux directory backend uses `openat2` beneath an
enrolled directory, rejects symlinks and mount crossings and keeps
the opened file identity. A port must prove equivalent confinement
and identity across renames before offering directory reads. The
S3 backend needs an enrolled origin and signing authority. Keep
the scoped transport, validation and request accounting. Catalog
lookup alone provides neither. Follow the [route checks][routes06h].

**Delivery.** The [published reader][owned06h] exposes a Rust
`RunStream` of retained visible batches. Today's [Python binding][py]
drains it synchronously. Its `on_batch` callback receives one
`pyarrow.RecordBatch` at a time on the caller thread. With
`observe=True` the scan returns observations after clean EOF.
Otherwise it returns `None`. A DataFrame is a consumer choice.

**Pull delivery.** In F1 expose the same sequence through Arrow C Stream
and Python's `__arrow_c_stream__`. Keep the callback available.
Choose one delivery mode per open. Both drain the same Reader logic.
Return a stable schema even for empty input. On demand, yield the next
batch, EOF or an error. Never infer EOF from an empty physical batch.
Early close stops new pulls and releases stream resources. A consumer
must release each returned array independently. Keep authorization
callbacks on the owning thread and refuse an incompatible execution
context. Preserve F1's Arrow major rules. Neither delivery mode
requires Frame.

Preserve the ownership contract of each binding.
Preserve row counts even with zero columns. Charge retained buffers
until release, including slices. Stop delivery on cancellation,
callback failure or read error. A delivered prefix cannot establish
completion. Only the host may start a new attempt. PostgreSQL may
still borrow a batch and apply its live selection before advancing.
This decision requires no PyArrow dependency or materialization in
PostgreSQL and no change to [06q](06q-postgres-batch-aggregates.md).

**Capability check.** Use the [06a manifest][m06h] to identify
supported combinations of target and architecture, binding, catalog
resolver, storage and authorization mode, operation and delivery
interface. Check the complete combination against the pinned artifact.
Separate flags for S3 and Python cannot establish Python S3 support.
Compilation, qualification and a live grant answer different questions.

For a new profile, refuse a missing or unknown required combination
as unsupported before dispatch, grant callbacks, resolution or data
access. Never substitute ambient credentials, a different pin or a
second reader. For a supported combination still check the current
grant and binding before use. Preserve existing typed refusals.
Keep these checks separate from [06l](06l-scan-controls.md) physical
preferences and scan evidence. A tile can change how bytes are read
within a grant. It cannot make an unsupported attachment legal.

[io06h]: 01b-serverless-catalog-attach.md#read-backend-contract
[routes06h]: 06b-scoped-read-handoff.md#catalog-and-storage-routes
[owned06h]: 02d-embedded-published-reader.md
[py]: ../../../src/backend/access/lakehouse/core/pgdatalake-python/README.md
[m06h]: 06a-release-contract.md#release-manifest-and-consumer-handshake

## Foundational items

[06l](06l-scan-controls.md) applies F2 and F5 to reader controls. Keep
assignment identity, physical range choices and retained credits separate.

Each item lists the failure its first test exercises. Each has an
acceptance vector below.

| # | Item | Layer | First failure to exercise |
| --- | --- | --- | --- |
| F1 | **Arrow contract.** The Rust API supports one `arrow` crate major at a time, today 60. It moves to a new major only after ProximaDB's DataFusion pin moves, in a new Lake I/O release line. The previous line stays supported until the 06a matrix retires it. Within one binary, Rust Arrow types never cross `arrow` majors. Different majors meet only through the Arrow C Stream interface. Importing a C stream needs `unsafe`, so the import lives in the bindings crate's single `ffi.rs` ([RULES §4](../RULES.md#4-code-style)). Python exports a pull stream through `__arrow_c_stream__`. | Contracts, bindings | A consumer on another major links two `arrow` versions and passes a batch across them. Require the C Stream path. Drop the stream mid-batch and check retention. |
| F2 | **ScanUnit.** A serializable, versioned partition **minted only by the host that authorized the statement or job**: pin, a digest of the ordered authorized inventory after deterministic manifest-level pruning (optional Bloom, page-index and runtime join pruning stay out of the digest), a half-open tile interval over that inventory, projection by field ID, a predicate-evidence digest, a stable partition ID, the statement and attempt epoch, a grant generation reference, an expiry and a binding tag the minting host can verify. No credentials or cache keys. The tag binds the epoch, so a retry under a new epoch needs a freshly minted unit. Each executor verifies the tag through the Authority port and rechecks the live grant. It then checks the inventory digest against an inventory it trusts: one re-derived from the pin, or one exported by the same host, such as the leader's DSM plan export for PostgreSQL parallel workers ([02](02-iceberg-reader.md)). All of this happens before any data-object request. This is the 01g run-bound descriptor together with its host-issued split ticket ([01k](01k-execution-decision.md)). | Contracts | Refuse before any data-object request: revoked grant, changed pin, an interval over a different inventory, a widened or misaligned interval (not on the deterministic tile boundaries), a tampered projection or tag, an expired unit, and a unit presented under another enrollment. The minting host rejects overlapping or duplicate coverage before dispatch. Snapshot IDs and other 64-bit fields encode losslessly, as decimal strings where 06a requires them. |
| F3 | **Frame plan.** Closed operator set: scan, filter, project, cast, per-partition limit, map, write, foreach. A global limit is the host's, or the serial driver's. Version the plan encoding. Unknown required operators refuse. | Frame | A limit pushed across an inexact filter or a cardinality-changing map. A filter on a field dropped from the output. |
| F4 | **Expression subset.** Extend the 02g typed predicate model into evaluable filter and projection expressions over Arrow compute kernels. Each expression declares exactness and SQL NULL semantics. Translations run one way, from a host expression into the subset: from DataFusion `Expr` (ProximaDB's logical IR under its ADR-097 D1) and from PostgreSQL quals. Each is tested against vectors, and anything untranslatable stays with the host. Do not create a separate IR. Each operation enters the shared Frame only after two hosts pass its vectors ([06g step 2](06g-arrow-transforms.md#order-owners-and-acceptance-tests)). Until then the host evaluates it. | Contracts, Frame | Decimal overflow, timestamp zones, collation and three-valued logic differ from the host. Decline before reading. |
| F5 | **Admission port shape.** Generalize 02d `ReaderAdmission` (streams, batches, bytes) into a port with reserve, shrink and release. Calls never wait for capacity and refuse with `Unavailable`. A consumer can be asked to release evictable bytes. Ratios, borrowing and evictable shares are [21a](21a-instance-ranges.md#memory-budget--2026-12-15) policy, decided after its measurements. Retained Reader batches stay under `ReaderAdmission` and outside the 21a cap until 21a decides otherwise. No spill format is introduced ([01k](01k-execution-decision.md)). Keep 02d's owner-held reservation: the buffers of each Reader batch share one batch reservation, so a retained buffer or slice keeps both charges of its whole batch after the stream closes, without `unsafe` or arrow-buffer's `pool` feature. Each reservation carries a resource class. The PostgreSQL implementation keeps retained output in `ReaderAdmission` and sends only 21a-tracked classes to the 21a ledger. Hosts do not `Buffer::claim` Reader buffers. A host that budgets memory funds `ReaderAdmission` from its own envelope, as [01k](01k-execution-decision.md) requires. A host operator that reserves the batches it retains, such as a DataFusion sort or a single-batch hash-join build, charges a Reader batch a second time from that envelope. A host counts a Reader batch once only if it reserves the copy from its envelope while the Reader batch is still charged, copies it, and then drops the Reader batch, including its `RetainedBatch` wrapper, and every reference to its buffers. The transient double charge lasts until the inputs are dropped. DataFusion's multi-batch hash-join build does this at the ProximaDB pin `7e7ae72`: it reserves each input batch as it arrives, then the concatenated copy, so its transient peak is about three times the build input before the inputs clear. Otherwise the double charge stands as a conservative over-count (01k, amended 2026-12-17): it can refuse work that would fit, never admit too much. The host's Admission port implementation reports, per statement, an upper bound on the double charge as Group 4 evidence: the peak Reader-retained bytes (`VisibleBatchStats::peak_retained_bytes`) while any operator that reserves its inputs holds Reader output, and zero only when no such operator consumes Reader output. DataFusion offers an `ArrowMemoryPool` adapter only under its opt-in `arrow_buffer_pool` feature. `Buffer::from_custom_allocation` is `unsafe` and stays out of scope under [RULES §4](../RULES.md#4-code-style). | Ports | A refused reservation leaves no partial allocation. A retained slice keeps its batch's charge until dropped. A host copy made before its reservation, or a Reader batch kept alive by another slice after the copy. An unreported double charge. |
| F6 | **Runtime and cancellation port.** No internal thread pool. Decode on the caller or on a host `Spawn`. Async I/O through the host runtime once the port exists. Until Group 4 passes, today's behaviour stands: the Reader runs on its own process-wide current-thread runtime (`storage.rs`) and, per 02d, refuses inside an entered Tokio runtime. A blocking adapter for PostgreSQL and Python. | Ports | Nested Tokio runtime. A backend callback on a helper thread. Cancellation while a fill is in flight. |
| F7 | **Batch transforms.** `map_batches` and `map_partitions` with a declared output schema and byte and batch credits. In-process for trusted code. Otherwise through a host `Isolate` port that runs the map over Arrow IPC in a host-owned worker. The host admits shared-memory bytes through Admission before mapping them. | Frame, bindings | Wrong output type, unbounded retention in a callback, abandoned iterator, failure after partial output, isolated worker death. |
| F8 | **Partition actions.** `foreach` runs once per row. `foreach_partition` runs once per partition attempt, including empty partitions. Distinguish attempt ID from a stable sink idempotency key. No automatic retry for arbitrary effects. | Frame | Lost acknowledgment, duplicate attempt, fenced commit, under [07](../07-transactions.md). |
| F9 | **Writer sink.** Each partition writes immutable data files and returns receipts. Commit preparation turns receipts into a protocol change. The host performs the conditional commit and remains the commit authority, following Spark's data writer and batch commit split. | Writer, commit preparation | Commit fails after files exist. Partial output must stay invisible through the old pin. |
| F10 | **Execution evidence.** Report which operators ran in the Frame, which were handed to the host, and any decline. Never count a host fallback as a native run. A declined fragment is never retried silently through another engine, as in ProximaDB [ADR-101](https://github.com/anvai-labs/proximaDB/blob/f528e178821bb31494c25a9299115f0d68a98efc/docs/12-design/adr/ADR-101-native-plan-evidence.adoc). | Frame | A declined native operator silently executed elsewhere. |

Freeze the designs of F1, F2 and F5 before extracting the Reader crate.
Group 4 implements the ports before Group 5 extracts it.

## ProximaDB composition on one node

```text
 one ProximaDB process (OSS, single node)
   SQL or DataFrame ─▶ DataFusion LogicalPlan ─▶ wide plan
   narrow prefix per input ─▶ Frame fragment + host-minted ScanUnits
        │ ProximaDB's own loop or morsel threads
        ▼
 ┌ executor (this process) ──────────────────────────────────────┐
 │ one Admission implementation per medium                        │
 │   execution reservations   │  Anvai range cache                │
 │ run_partition per ScanUnit, Frame fragment over Reader tiles   │
 │ output batches ─▶ native or DataFusion wide operators          │
 └────────────────────────────────────────────────────────────────┘

 Multi-node placement, membership, fencing and retry are commercial
 coordination under ProximaDB ADR-084 D2, outside the OSS tree. They
 consume the same ScanUnits and never mint them.
```

The Frame fragment replaces nothing in ProximaDB's planner. It moves the
narrow prefix next to the governed scan, so pushdowns and partition
actions behave the same in Python, PostgreSQL and ProximaDB.

## Revised delivery order

This refines the [06e stages](06e-lake-io-transition.md#delivery-order).
Letters there remain valid.

| Group | Deliverable | Depends on | Exit |
| --- | --- | --- | --- |
| 1 | This spec, 00, 06a, 06e, 06g and 01k amendments, the embedded benchmark specification ([06f](06f-portable-planning.md#embedded-demonstration-contract)), and ProximaDB ADR proposals below | None | Reviewed decisions for F1, F2, F5 |
| 2 | Baselines before refactoring: Python against DuckDB ([06f](06f-portable-planning.md#embedded-demonstration-contract)), the PostgreSQL SF10 rig, the ProximaDB native path. Record build size and compile time of the Reader profile. | None | Retained samples and build hashes, with [RULES §10.1](../RULES.md#101-benchmark-cost-reporting-2026-12-15) cost receipts |
| 3 | Contracts crate: pins, refusals, capabilities, ScanUnit, expression subset. Fixture files for every vector below. `anvai-io-plan` already exists. | 1 | A dependency-graph check forbids host, Arrow-major or I/O dependencies |
| 4 | Ports: Admission (generalizing `ReaderAdmission`, with the 21a ledger as one implementation, per decision 3), Authority, Cancel, ObjectIo, Spawn, Meter | 1, 3 | Embedded Rust and PostgreSQL implement the ports they use and pass the F5 and F6 vectors. ProximaDB follows in its own pull requests. |
| 5 | Reader and Writer crates, Writer separated from commit preparation, compatibility re-exports in pgdatalake-core | 3, 4 | Separate locked graphs and the 02d oracle for embedded Rust and PostgreSQL, and the F2 acceptance vectors below in embedded Rust |
| 6 | Frame crate F3, F4, F7, F8, F10, the `Isolate` port, `run_partition`, Python Frame | 5 | The F3, F4, F7, F8, F10 and Coverage acceptance vectors below; the 06h F9 vector gates Frame `write` in 8F |
| 7 | Reader performance comparison before and after extraction, kept as a CI ratchet | 2, 5 | No regression beyond noise on matched inputs, with RULES §10.1 cost receipts |
| 8 | Reader release: versioned artifacts, Arrow-major matrix, C ABI with the Arrow C Stream export and import, the Python binding's `__arrow_c_stream__`, and qualification of every Reader consumer ([06a](06a-release-contract.md)). The Writer follows its own 06e track. | 7 | Reader release gate: the F1 vector through the released C ABI and Python binding (C Stream), and the F2, F5 and F6 vectors rerun on the released artifacts |
| 8F | Frame release line: its own artifacts, receipts and qualification (06a). `write` and the F9 sink ship only once the Writer has its own release receipts ([06a](06a-release-contract.md), [06e](06e-lake-io-transition.md)) and the 06h F9 vector passes on the Writer's released artifacts; until then the Frame declines `write`. | 6, 8; the Writer track for `write` | Frame release gate |
| 9 | Dedicated `anvai-lake-io` repository | 8 (and 8F if the Frame has shipped), plus evidence of an independent release cadence, license and name clearance | Frozen single tree, identical fixtures |

### Frame acceptance vectors

The vectors below are specifications today. Group 3 turns them into
fixture files. Run each in Python, embedded Rust, the ProximaDB adapter and,
for the items PostgreSQL uses (F2, F4, F5, F6, F9), the PostgreSQL host,
on the same pinned input with deletes. Groups 4 and 5 need only the hosts
their exits name. Two oracles apply. PyIceberg plus
Arrow judges data. A recording sink, an append-only, durably flushed log
of attempt ID, partition ID, idempotency key and outcome, judges action
semantics.

| Item | Vector and expected result |
| --- | --- |
| F1 | A batch passed from a different `arrow` major through the C Stream equals the oracle. Dropping the stream mid-batch releases its retention. |
| F2 | Each refusal case in F2 fails before any data-object request, recorded by an independent request recorder. Encoding vectors cover 64-bit IDs above 2^53, signed boundaries and decimal-string snapshot IDs ([00](00-integration-contracts.md), [06a](06a-release-contract.md)). A PostgreSQL parallel worker verifies against the leader's export and makes no catalog request. A valid unit replayed on another executor reads the same rows. |
| F3 | A per-partition limit `k` after an inexact filter returns min(`k`, filtered rows in that partition) rows, a sub-bag of that partition's host-filtered rows, and the host's global limit `n` over several partitions returns exactly min(`n`, filtered) rows, forming a sub-bag of the oracle's filtered rows. A filter on a dropped field reads it internally and omits it from output. A cardinality-changing map blocks limit movement. |
| F4 | Each expression matches the oracle including NULLs, or declines before reading on overflow, zone, collation or three-valued differences. |
| F5 | A refused reservation leaves zero tracked bytes. A slice retained after the stream closes keeps its charge until dropped. A host that funds `ReaderAdmission` from its envelope, reserves a copy while the Reader batch is charged, copies it and drops every reference to the batch counts that batch once, and the copy is never resident unreserved. A host that keeps the Reader batch reports a double-charge bound in its Admission port evidence, with or without a Frame; for a sort over `N` Reader batches of known capacity, the bound is at least their total capacity. Retained output never reaches the 21a ledger. Helper threads in PostgreSQL never contact the ledger owner. |
| F6 | No nested runtime panics. No backend call occurs on a helper thread. Cancellation during a fill ends the scan with a cancellation error and releases its reservation. |
| F7 | `map_batches` returning zero, one and many batches matches the oracle, including empty input with the declared schema. A wrong output type, a callback exceeding its credits and an isolated worker death each end the partition with a typed error and no partial result. |
| F8 | `foreach_partition` on an empty partition records one invocation, and `foreach` records none; on a partition of `m` rows `foreach` records `m`. A lost acknowledgment, a duplicate attempt and a fenced commit each leave exactly one effect per idempotency key in the recording sink. A grant revoked while a callback holds a batch is terminal, with no partial action acknowledged. |
| F9 | A sink failure after two of four partitions wrote files leaves nothing visible through the previous pin, and the receipts reconcile. |
| F10 | A declined operator appears as declined in the evidence, and a host fallback is never reported as a Frame run. |
| Coverage | `map_partitions` over disjoint tiles: the union equals the oracle with multiplicity and NULLs. No tile appears twice. A host asked to mint overlapping or duplicate units refuses before dispatch. |

## ProximaDB ADR and TD proposals

Filed separately in ProximaDB under its convention. Listed here for review.

| Existing decision | Conflict with this direction | Proposed change |
| --- | --- | --- |
| ADR-039 engine seam | `ExecutionPipelineResult` materializes rows. `execute_sql_stream` already streams `RelationalRow` with cancellation and a row limit, but PGWire does not use it. | Change that stream's payload to Arrow batches with typed errors, including cancellation and row limits, and wire PGWire to it. Rows become a PGWire adapter. |
| `proximadb-iceberg-engine` and `pinned_iceberg.rs` beside the Anvai Reader | Two pinned Iceberg read implementations. 06e requires one per operation. | Converge pinned reads on Anvai or record the split, with row-policy and mask parity as a gate. `proximadb-iceberg-engine` stays the single Iceberg writer and commit authority (ADR-097 D3). |
| ADR-054 non-goal "no distributed MPP now" and the Ballista blueprint | Ballista distributes DataFusion plans, not native operators or Frame fragments | ProximaDB [ADR-103](https://github.com/anvai-labs/proximaDB/blob/ccad493583b4ee79ad4541bf917e503adbd7f2cc/docs/12-design/adr/ADR-103-distribution-substrate-worker-pools-and-object-store-exchange.adoc) (proposed) chooses the substrate for DataFusion-planned and Frame fragments and is accepted, amended or withdrawn on its TD-DIST-1 measurements. Each step is taken only when the one before misses its targets: scale up on one node first; then narrow fan-out on ScanUnits, with the host certifying complete disjoint coverage ([01k](01k-execution-decision.md)); then governed stage exchange through object storage with per-attempt commit markers. Executors come from a warm worker pool on Kubernetes; Ballista is deferred behind a measured trigger. If one node meets every target, ADR-103 is withdrawn and the ADR-054 non-goal stands. Serializable ScanUnits and partition-aware operators stay required. |
| `native_tiles` runs one partition with its own pull scheduler | Implementing `split_parallel` would not reach this path. The TD-OLAP-12 morsel scheduler is default-off and serves only the Parquet scan operator. | Make `native_tiles` scans multi-partition from Anvai tiles, or route them into the morsel scheduler, after disjoint coverage is proven. |
| ADR-100 request meter, `IopsBudget` coalescing, ADR-085 warm tier | The Anvai S3 route uses its own transport and per-attempt meter, outside ADR-100's HTTP boundary | Implement the Meter and ObjectIo ports with the ADR-100 connector, so Anvai's object I/O goes through the metered client. Anvai receipts stay diagnostic and reconcile to ledger entries. |
| ADR-097 D1: DataFusion `LogicalPlan` is the single logical IR | A Frame plan could become a second IR | The Frame fragment enters ProximaDB as a physical `ExecutionPlan` adapter over a ScanUnit. The Frame plan never replaces or extends the logical IR. |
| Byte budgets: ADR-086 `CompactionMemoryBudget`, `native_tiles` limits and permits, `ReaderAdmission` | No budget spans execution, retained batches and caches. `proximadb-memory-pool` is an object pool. | Implement the F5 port over the existing budgets rather than a parallel mechanism. |

## Co-design across repositories

Four repositories implement this direction. Each decision has one owner.
Consumers record adoption in their own decision system and link back to
the owning text at a fixed commit. A change to this spec triggers
re-reconciliation in each consumer.

```text
            pgdatalake (public)                  owner of Lake I/O contracts
   Lake I/O closure (Lock rule), fixtures       Reader, Writer, Frame source
        │ revision + file digests                PostgreSQL host
        ├──────────────────────────────┐
        ▼                              ▼
 ProximaDB (Apache-2.0)          anvailake (private operator)
 ADR-102 adoption, TD-LAKEIO-*   contract lock, integration notes
 single-node engine host:        PostgreSQL reader pool: placement,
 planner, native operators,      tenancy, rollout, billing, receipts
 exchange format
        │ OSS crates + adapter pin     │
        ▼                              │
 anvaiops (private commercial          │
 service around ProximaDB)             │
 multi-node coordination,              │
 hosted Frame jobs, tenancy            │
        │                              │
        └──── run the same vectors ────┘ ─▶ receipts cite revision + digest
```

| Step | Rule |
| --- | --- |
| Decide | Contract semantics change only in pgdatalake specs, under the [change protocol](00-integration-contracts.md#change-protocol). A consumer ADR can adopt, restrict or decline a contract. It cannot redefine one. |
| Lock | The Lake I/O dependency closure is 06h and every specification it links or names as an owner: [RULES](../RULES.md), [00](00-integration-contracts.md), [01k](01k-execution-decision.md), [02](02-iceberg-reader.md), [02c](02c-parquet-range-delivery.md), [02d](02d-embedded-published-reader.md), [02e](02e-read-window-policy.md), [02g](02g-predicate-evidence.md), [05d](05d-parquet-emission.md), [06a](06a-release-contract.md), [06e](06e-lake-io-transition.md), [06f](06f-portable-planning.md), [06g](06g-arrow-transforms.md), [06k](06k-arrow-table-writes.md), [06m](06m-scan-helpers.md), [07](../07-transactions.md), [08b](08b-io-cost.md), [15](../15-staged-writes-and-caching.md), [21a](21a-instance-ranges.md), [23](../23-reader-reuse.md) and [06i](06i-lake-compute-topology.md) with every specification 06i links, plus fixture files once Group 3 creates them. A change to 06h or 06i that adds a link extends the closure. anvailake adds the closure to its contract lock at its next candidate advance. That advance moves every locked input to one revision and requires its release review. ProximaDB's adapter holds its own pin; consumers check that it names the same revision. anvaiops consumes Lake I/O only through ProximaDB's pinned crates and records that revision with each image. A consumer never depends on text outside its lock. |
| Verify | Each host runs the shared vectors against its own build and records revision, digests, lock graph and binary digest. A receipt from one host never qualifies another. |
| Reconcile | A consumer decision that conflicts with a contract opens a pgdatalake spec change, not a local workaround. Record the conflict in the consumer's register until resolved. |
| Retire | A superseded contract stays readable until every lock has moved. Remove it only after the last consumer advances. |

### Decision register · 2026-12-17

anvailake operates the PostgreSQL product. anvaiops is the private
commercial service around ProximaDB and owns its multi-node coordination
(ProximaDB ADR-084 D2). Its cells name obligations only. Its own decision
records are private.

| Decision | Owner | ProximaDB | anvailake | anvaiops | Status |
| --- | --- | --- | --- | --- | --- |
| Reader is a native reader, not an engine | 06h | ADR-102 D1 | positioning quotes the claim | no engine claim; hosted transform wording gated on hosted vectors | Proposed |
| Crate layers and host ports | 06h, 06e | ADR-102 D2 | none until a hosted profile | commercial crates depend on OSS crates only | Proposed |
| Arrow contract F1 | 06h | ADR-102 D3, TD-LAKEIO-2 | per-image receipt; no Rust-type crossing between majors | records the pinned revision with each image | [Accepted 2026-12-22](#group-5-preparation-ports-and-module-order-2026-12-22) |
| ScanUnit F2 | 06h, 01k | ADR-102 D4 | reader pool consumes host-issued split tickets, never mints | coordinator consumes, never mints | [Accepted 2026-12-22](#group-5-preparation-ports-and-module-order-2026-12-22) |
| Expression subset F4 | 06h, 02g, 06g | TD-LAKEIO-5 | none | none | Proposed |
| Admission port F5 | 06h, 21a, 02d, 01k | ADR-102 D8, TD-LAKEIO-4 | byte budget per cluster, separate from throughput | executor sizing from the budget plus untracked overhead | [Accepted 2026-12-22](#group-5-preparation-ports-and-module-order-2026-12-22) |
| Runtime port F6 | 06h | TD-LAKEIO-4 | none | none | [Recorded object I/O](#f6-recorded-object-runtime-2026-12-21), [worker admission](#f6-worker-admission-and-progress-2026-12-21), host adoption pending |
| Frame F3, F7, F8, F10 | 06h, 06g | TD-LAKEIO-5 | none; the PostgreSQL product runs no customer callbacks | hosted jobs a separate profile with its own receipts | Proposed |
| Writer sink F9 | 06h, 05d, 07 | ADR-102 D2; ADR-097 D3 writer unchanged | none | none | Proposed |
| Streaming seam | ProximaDB | ADR-102 D6, TD-LAKEIO-2 | none | none | Proposed |
| One pinned Iceberg read path | 06e | TD-LAKEIO-1 | none | none | Proposed |
| Distribution substrate | ProximaDB | ADR-103 (proposed; would resolve the ADR-102 D5 deferral on acceptance), TD-DIST-1 | none | coordinator runs the worker pool and chooses committed attempts, consuming ScanUnits it never mints; the host certifies coverage | Proposed |
| Cache, coalescing and meter owners | 23, 02c, 02e | ADR-102 D7, TD-LAKEIO-3 | billing consumes reader meter events | hosted metering depends on the ADR-100 owner | Proposed |
| Compute topology: writer, readers, standbys, fan-out | [06i](06i-lake-compute-topology.md) | maps onto ADR-063 and ADR-095, and ADR-103 (proposed) for fan-out; adoption by its own ADR | writer placement, reader pool and ports per 06i | candidate adoption through ProximaDB's ADRs | Proposed |

## Alternatives considered

| Option | Result |
| --- | --- |
| Keep transforms in each host (the earlier 06g step 3 and 4 placement) | Rejected. Four copies of attempt, coverage and retention rules. |
| Put DataFusion inside Anvai and expose its DataFrame | Rejected. Every Python job pays for a full engine, the DataFusion version locks all consumers, and per-pull authority would cross DataFusion's scheduler. |
| Build a full engine in Anvai with joins and aggregation | Rejected now. The [06g engine test](06g-arrow-transforms.md#when-would-a-separate-engine-be-justified) still applies. |
| Ship a parallel local runner in the Frame | Deferred under 01k until a measured gap. |
| Run the Frame as a node service | Deferred. Requires the [06e](06e-lake-io-transition.md#deployment-experiments) overlap measurements. |
| Optional narrow Frame above Reader and Writer, wide operators and scheduling delegated | **Chosen.** |

## Superseded

2026-12-29. Resolve the open version rule for ScanUnit execution.
A codec can read a unit that its host cannot run. Require the exact
version in both the qualified profile and the loaded executor.
The announcement mechanism remains open. *(2027-01-01: settled by the
[support record](#support-record-v1).)*

2026-12-28. The owner resumed the Reader part of Groups 3–5
to verify the contract and ports before the split. The December 22
hold still applies to Frame and to Python and ProximaDB adapters.

**2026-12-17 · A funding host counts a retained slice once.** F5 said that
a host funding `ReaderAdmission` from its envelope counts a retained slice
once, and its first failure was "A charge transferred to a host is counted
once". All buffers of a Reader batch share one reservation, and host
operators such as a DataFusion sort reserve the batches they retain, so
counting once holds only after a reserved copy and a full drop of the
Reader batch. F5 now allows otherwise a conservative double charge that
the host's Admission port reports. The matching 01k change is in
[its Superseded section](01k-execution-decision.md#superseded).

**2026-12-22 · Three gates before the Reader crate.** Group 4 included
`Isolate`, which only the Frame uses. It is now in Group 6. Group 5 asked
every host for its ports, a locked graph and the 02d oracle before the
crate could land. Embedded Rust and PostgreSQL now suffice, because
ProximaDB pins a revision and qualifies it in its own repository. Group 5
also asked every host for the F2 vectors. Embedded Rust runs them first,
because PostgreSQL workers read the leader's plan export and execute no
ScanUnit yet. The Reader release in Group 8 still needs all of them.

Amendments to 06g, 01k, 06a and 06e are recorded in their own Superseded
sections.

## F9 table actions · 2026-12-21

[06k](06k-arrow-table-writes.md) specifies the server-side terminal sink,
bounded file emission and the visibility tests for CTAS, append and full
overwrite. This extends the proposed F9 contract. Existing owners of
transaction, publication and recovery remain unchanged.

## F9 implementation status · 2026-12-21

The [05d file encoder](05d-parquet-emission.md) is an internal part of
group 5. It accepts ordered Arrow batches independently of the eventual
Frame API. Group 5 still requires its host and conformance gates.
[06k](06k-arrow-table-writes.md) owns table-action acceptance, including
checks on failed attempts and pinned reads, before group 8F exposes
Frame write operations.

## F5 retained output funding (2026-12-21)

A host running several recorded reads can know its remaining memory
while each plan still sees room. Give the Rust host one optional
`ReaderAdmission::funded` constructor. Its nonblocking reservation
function accepts the exact nonzero backing capacity of **retained
output** and returns an owned, thread-safe lease or refuses. The
constructor binds funding before any clone exists. A host can adapt
its own pool without implementing another allocator or exposing its
policy to the Reader.

```text
  compact visible Arrow projection
           |
  plan and shared caps checked
           |
  reserve from host outside locks ---- refusal -> Unavailable
           |
  lock plan then owner, recheck both -- race -> unlock, drop lease
           |
  charge both once, attach to all buffers and wrapper
           |
  last reference -> release both counters, then drop host lease
```

* Preserve [02d admission](02d-embedded-published-reader.md#host-admission-for-recorded-reads--2026-12-14).
  A known Reader limit fails with its existing resource error before
  contacting the host. A racing local refusal must release provisional
  credit and leave both peaks unchanged. Neither reserve nor release
  may run under a Reader accounting lock. The host must not wait for
  capacity, panic or call a backend API on either path. A lease owns
  its release state even if the admission owner is gone. Any thread
  may drop the last slice. A zero-byte batch still needs a batch slot.
* Fund delivery only. Decoder scratch, [06l ranges](06l-scan-controls.md)
  and private PostgreSQL helper transport have independent lifetimes.
  Retained output never enters 21a. The exact charge cannot shrink
  while a slice retains its backing. Only a credit that no buffer shares
  yet can [shrink](#admission-port). An up-front reservation of the
  full output ceiling would strand credit while a stream is idle.
* Keep the ordinary constructor and existing host defaults. A host
  needing a statement peak scopes one owner to all its statement reads.
  The owner high-water mark includes overlapping batches across plans.
  It bounds possible double charging of retained input. It cannot
  measure a host's copies. A host must reserve those separately before
  copying. A long-lived owner's peak spans its lifetime.
* Exercise host refusal through a recorded stream, late local refusal
  after provisional funding, cross-thread release of slices, count-only
  output and a reserved host copy. Check cancellation after funding and
  before delivery. No new caller setting or downstream pin follows.

**2026-12-31 · Count-only stream lifetime.** Read the native
recorded fixture with no projected fields, one stream slot, one
batch slot and no byte credit. Keep a clone of the retained wrapper
after dropping the original. Closing the partial stream first
leaves a two-row batch and only the batch charge. Dropping both
wrappers first leaves only the stream charge. Partial reads have
no completed observation. Reopen and check batches of two and
three rows, completion only at end of stream and no remaining
charges. This does not exercise C Stream or cross-major delivery.

**2026-12-31 · Empty inventory and zero-column rows.** Give
two recorded Rust streams the same admission owner with one stream
slot, zero batch slots and zero bytes. Project no fields in either
case. The empty manifest list needs only the metadata and list
requests. Require completion with no row group or file open work.
The nonempty inventory must refuse delivery for lack of a batch
slot even though it requests zero bytes. It has no completed
observation. In both cases check released charges before dropping
the stream. Repeat the terminal pull with no new grant check or
request. Reopen the empty inventory after the refusal.

**2026-12-31 · Repeated score projection.** Use the five-row
native fixture with two physical layouts. Request fields 7, 17
and 7 in that order through the direct and loopback REST routes.
Apply the equality delete without exposing field 11. Check both
score columns share one array, verify the field metadata and keep
the null beside prefix 22. Hold both score references from the
last batch through EOF. Dropping one must leave the retained
charge intact. Drop the other and require all credit back. This
is distinct from the six-row physical example in 02d.

**2026-12-31 · Metadata ownership.** A clone of Arrow
`Metadata` can keep the original map alive after the last
field or schema expires. Test the field ID map after the
buffer reservation has been reused and released. Also project
a batch with synthetic schema metadata to zero columns. Drop
the retained wrapper and require the batch slot back without
any call to reserve host bytes. The raw batch still reports two
rows. After dropping that batch, check the metadata survives
alone and disappears with its last clone. Payload credit does
not cover this separate lifetime. Keep host schema limits.

**2026-12-31 · F5 sort and copy.** Replay
`reader-f5-output-v1.json` with 16 one-key batches. Verify the
original buffer addresses on retention. Sorting holds 4,352
bytes in Reader charges plus an equal host charge for the same
storage. The next byte must fail. Separately keep a slice of
one 16-byte input and retain a second. A third plan still has
a batch slot but no host funds. Refuse it and the attempted copy
reservation. Drop the second input, reserve 16 bytes for the copy,
then copy the key. Only that reservation survives the last slice.
These peaks cover the stated charges, not process memory.

## Group 3 contracts crate, first part (2026-12-22)

[anvai-io-contracts](../../../src/backend/access/lakehouse/core/anvai-io-contracts/src/lib.rs)
holds the Iceberg table model, `StorageError`, the predicates a host may
offer a scan, the read window mode and the run records. It performs no I/O,
forbids unsafe code and depends on `serde`, `serde_json` and `uuid` only.
[The kit check](../../../scripts/test_reader_conformance.py) fixes that
list and refuses Arrow, Parquet, `object_store`, Tokio, `reqwest` or the
core anywhere below it.

**2026-12-30 · Group 3 dependency check.** Follow the packaged
workspace lock from the unique local contracts crate at its manifest
version. A disconnected registry copy of that crate contributes no
edges. Check both `arrow` and individual `arrow-*` packages. Even
`arrow-schema` alone would tie the contracts to an Arrow version.

**2026-12-30 · Direct package names.** Check the keys in the
contracts manifest and the resolved names on its direct lock
edges. A manifest can alias another package as `uuid`. Require
one edge each for `serde`, `serde_json` and `uuid`, in any order.
A second version of the same dependency counts as another edge.
At the local `anvai-io-plan` root require no edges. Resolve each
root at its own declared or inherited version. This checks names
and graph shape. It does not authenticate a source.

**2026-12-31 · Contracts in isolation.** After testing the
unpacked workspace, run the locked release tests offline with
only `anvai-io-contracts` selected. A workspace build can
combine features requested by different packages. For example,
the core enables UUID generation while the contracts crate
requests serialization. A direct consumer cannot depend on the
core enabling a feature. Keep the separate dependency checks
and the standalone Reader tests.

**2026-12-31 · Core dependencies.** Check that the packaged core
names the two local crates in its manifest and uses their relative
paths. For each one require a single direct lock edge from the
local core to the same local root checked above. A disconnected
registry copy is allowed. A missing, duplicate, ambiguous or
wrong-version edge fails, as does selecting the registry copy
at the same version. This checks the packaged graph. It leaves
the independent Group 5 graph open.

Follow dependencies and Cargo replacement edges, including their
version and source qualifiers. Keep packages with the same name
and version from different sources distinct.
Where a path package shares its name and version with a registry
package, Cargo omits the source on the path edge. A dependency
that resolves to no package fails the check. A disconnected Arrow
package elsewhere in the workspace is allowed. This checks the
lock as packaged. Group 5 still needs a separate locked Reader
graph and host evidence.

The move keeps SQL, the C header, metadata JSON and error texts. The old
paths `pgdatalake_core::catalog::metadata` and
`pgdatalake_core::storage::StorageError` stay as re-exports. Three things
changed for Rust hosts:

* `StorageError` no longer implements `From<object_store::Error>`. Storage
  maps provider errors itself, with one mapping for reads that repeats
  neither the object nor the provider's text when access is refused.
* Four table model methods that were private to the core are public, since
  the core now calls them across a crate boundary.
* For the same reason `IntegerSet::{from_json, overlaps, values}` and
  `ReadWindowGrowth::{DEFAULT, prefetch_footer, promote_at_open}` are
  public, also through the old core paths. `bind` and
  `IntegerBuildDomain` are public in the contracts crate only.

The predicates are `ScanPredicate`, the signed integer conditions a host
binds by field ID and the bounded summary of a join build, which keeps at
most 256 non-NULL observations per column. A complete sparse domain
uses up to four alternatives of at most 64 keys each. See the
[observation budget](02d-embedded-published-reader.md#finite-semi-join-keys).
The JSON of `ScanPredicate` travels to parallel workers, so
[tests](../../../src/backend/access/lakehouse/core/anvai-io-contracts/tests/predicate.rs)
fix it. `scan` no longer needs `published_reader` for its own predicate
type. `ReadWindowGrowth` sits here and not in `anvai-io-plan`, because it
is serialized and that crate uses the standard library only. The two
limits that the C header exports keep their literals in the core, where a
compile-time check ties them to the values here.

The run records are the request, the record and the release manifest of
[01d](01d-run-input-foundation.md), with the snapshot pin, their rules and
their refusals. This crate cannot hash. Digests and signatures stay in the
core, which passes in what it computed. The old path
`pgdatalake_core::catalog::run_input` stays valid. `RequestWire`,
`RecordWire` and `ReleaseWire` are public in the contracts crate only.
Only their `decode` can build one, so no host can hold a request or record
that skipped the rules. `ReleaseWire::decode` checks the shape and
`validate` the values, because the record is judged in between.
[Tests](../../../src/backend/access/lakehouse/core/anvai-io-contracts/tests/run_input.rs)
fix the JSON and the refusals.

[ScanUnit v1](#scanunit-v1) is here too, as the record, the bytes its
inventory digest covers and the checks that need no I/O, clock or key.
`SealedScanUnit::open` hands the exact message to the host before any
claim can be read, and `ScanUnit::new` applies the same rules when a host
mints one. The JSON bytes are limited to 1 MiB and the tag to 8 KiB, both
before anything is hashed. The tag may hold a key ID, since this crate
never looks inside it. `ScanUnitRefusal` names each refusal with a stable
code. It reuses `denied`, `changed_binding`, `pin_mismatch`, `unavailable`
and `unsupported_contract` from [06b](06b-scoped-read-handoff.md).
[Tests](../../../src/backend/access/lakehouse/core/anvai-io-contracts/tests/scan_unit.rs)
compare the JSON, the tagged message and the inventory with bytes that a
[separate script](../../../src/backend/access/lakehouse/core/anvai-io-contracts/tests/fixtures/scan_unit_v1.py)
computes. No host mints or executes a unit yet.

Capabilities and the other fixture files of Group 3 remain open. *(2027-01-01:
the fixture files are in the [kit](reader-conformance.md), and the
[support record](#support-record-v1) covers capabilities for scan units.)*

## Group 5 preparation: ports and module order (2026-12-22)

F1, F2 and F5 are accepted as written above. This section fixes the shapes
that Groups 3 to 5 implement, so that the Reader can leave
`pgdatalake-core` as the crate `anvai-io-reader`.

Three gates change:

* `Isolate` serves the Frame only. It moves from Group 4 to Group 6.
* The Reader crate may land once the ports pass their vectors in embedded
  Rust and in PostgreSQL. ProximaDB adopts them in its own pull requests
  and keeps its own receipts.
* PostgreSQL parallel workers keep reading the leader's plan export. The
  first ScanUnit executor is the embedded Rust Reader. The PostgreSQL part
  of the F2 vector stays open until its workers consume ScanUnits, and it
  still blocks the Reader release in Group 8.

### Module order

A module may use the ones before it. Nothing points back.

```text
contracts, plan -> manifest -> memory -> storage -> cache -> read root
  -> catalog -> reuse -> parquet -> scan -> table reader -> read binding
  -> published reader
  -> host: ffi, session, scan helpers, statistics head, managed tables,
     publication, writers
```

`manifest` decodes and encodes manifests and manifest lists. It names only
the contracts crate, so it comes first.

The read root is the checked way to open one object: its path rules,
limits and errors, for a bound table and for a plain location. It knows no
catalog and no scan plan. These upward references need no port, because
code moves instead:

* The catalog request meter moves from `reuse` to `catalog`.
* Planning a retained table observation moves from `reuse` to the table
  reader.
* The published inventory stores any serializable plan and names no type
  of `scan`.
* Admission of a published plan moves from the read binding to the
  published reader.
* `open_for` moves from `scan` to the read root. Reusing a statement's
  open handle for a bound root stays in the read binding, above `reuse`.
* The memory report that reads `cache` and `reuse` moves to the host.
* Clearing the private ranges together with the block cache moves above
  both, into `reuse`. The public path `cache::clear` stays in
  `pgdatalake_core`.
* The scan helpers build their own file batch. Parquet returns the parts
  and calls a reservation step they pass in, which funds the row index
  before it is filled.

Host code in `reuse` and `memory` moves with the Reader and keeps its
`host-integration` gate where it has one. The feature stays on by default
in `pgdatalake-core`.

### Internal ports

These replace upward references. They are private to the Reader, and none
of them is a public extension point.

| Port | Owner | Contract |
| --- | --- | --- |
| `RangeLease` | storage | Answers whether a handle must read for itself, states the object's length and reads one range. It is `Send` and `Sync`: several threads may read through one lease, and the read future is `Send`. Dropping a pending read cancels it and lets a waiting reader take over. The host's live reuse switch is read at each exchange with the instance cache, never once when the lease is bound. |
| `HandleScope` | storage | Ends with the last clone of a handle. In this order it removes the handle's entries from each cache, returns their credit with no cache lock held, flushes, and only then drops its leases. |
| `ScopedEntries` | storage | One cache's part of that: forget a scope's entries and return the credit that funded them. |
| `CreditOwner` | memory | Registers with the ledger owner, reserves credit and flushes releases. A process registers one constructor. The owner's address, its epoch, the pending releases and the budget switch belong to the backend thread. A helper thread never reaches the owner. |
| Published address | reuse | A slot on the backend thread holds the host function that returns the current ledger owner. The host fills it when it attaches. |
| Marker store | memory | The host passes the atomic store that commits a memory table. A host build without one does not compile. It never falls back to a plain write. |

Credit returns to the ledger that granted it, whichever thread drops the
last reference. No credit can be stranded on a helper today, because
helpers do not start while the memory budget is on. A handle that a helper
opens for itself also ends there, but nothing funded its entries. A test
must pin which thread ends the statement's own handle before helpers and
the budget may run together.

**2026-12-29 · Statement handle lifetime.** The Rust host test starts
two idle scan helpers under the same statement handle with the memory
budget off. Seed one cache entry. Drop the original read and end the
statement and pool in both orders. The entry must survive the first
owner's release. The caller must retire it on the last release.
As a control, send an extra clone to another thread and drop it
there last. The same cleanup must then run on that thread.

This covers pool startup and shutdown without file dispatch. Keep
budgeted helpers disabled pending the 06m bounds, return of credit
to the granting ledger and PostgreSQL integration tests.

**2026-12-29 · Cancellation during a file open.** Start the pool,
then drop the original read. In one case end the statement before
dispatch. In another keep it through pool shutdown. Repeat the
extra clone control. In each case hold the first range request at
the test origin. The helper must borrow the shared handle and
release its clone before cancellation returns to the caller.
The cache entry must remain until the final release. The separate
[partial grant test][g06h] checks pending opens and range
charges with delivered output still held. Both tests keep the
memory budget off.

[g06h]: 06m-scan-helpers.md#file-opens-and-outstanding-helper-requests-s4c

Whether a helper may exchange data with the instance cache is a question
of reuse and not of credit. The instance client decides it and
`CreditOwner` does not.

**2026-12-31 · Required generations at the admission limit.**
With host integration enabled, exercise the Rust range reader
with zero cache capacity and with 4,096 optional admissions.
In both cases the next optional task gets no lease. Require
a supplied validator even then. Reject mismatched authority
before I/O. For two tasks from one handle on the same key and
snapshot, require the first to fail when the object differs.
Restore the expected object and require the second to succeed.
A clone of the first must repeat its refusal without another
request. Check exactly two conditional reads of bytes 4 through
11, returning 412 and 206 in order. This leaves host integration
qualification open.

### ScanUnit execution versions

**2026-12-29 · Design approved.** To admit a request, require the
exact ScanUnit version in two places for the same complete Reader
profile. The [06a manifest][m06h] must record qualification for the
pinned artifact. The loaded executor must support that version.

Match target and architecture, binding, operation, catalog resolver,
storage route, authorization mode, format and delete handling, and
delivery together. Verify that the loaded executor belongs to the
pinned artifact generation. A package and its binary can have
different digests. The [switch checks][switch06h] still apply.

Missing support on either side disables execution. Never infer a
version from a range, a shared codec or a different profile. Never
downgrade the request. Require the 06a matrix for each version.

Check the host's requested profile and version before dispatch,
grant callbacks, resolution or storage access. Refuse unsupported
combinations at that point. Do not inspect the sealed claims to
perform this check. For a supported request, verify the tag first,
then require the authenticated version to match the request during
decoding. All [six checks](#scanunit-v1) still precede delete and
data reads. Existing recorded reads retain their grant order.

**2026-12-31 · Version examples.** The [contracts replay](../../../src/backend/access/lakehouse/core/anvai-io-contracts/tests/scan_unit_versions.rs)
uses the [portable cases](../../../src/backend/access/lakehouse/core/anvai-io-contracts/tests/fixtures/scan-unit-versions-v1.json)
for the decision below. It also omits and substitutes each profile
dimension in turn. A matched synthetic profile still needs a valid
tag, the exact authenticated version and a live grant. The replay
simulates host events and performs no dispatch or I/O. Advertisement
and execution remain open.

Give the artifact and executor v1 on route A
and v2 on route B. A request for v1 on A may proceed to the six
checks. Swap only the executor's routes. Both sides still list
v1 and A, but the same request must now fail. Also test missing
support, a different loaded generation and a request for v2 on A.
Require zero dispatches, grant callbacks and origin requests on
each refusal at this stage. Even a matching pair must refuse a
revoked grant. Synthetic profiles qualify no artifact and imply
no v2 codec.

This decision selects no wire format or discovery interface. *(2027-01-01:
the [support record](#support-record-v1) does.)*
No runtime advertises ScanUnit execution. The v1 record codec and
the source kit establish no such support.

### Support record v1

2027-01-01 · The owner decided how a build announces what it supports.
The release manifest and the loaded library each hold one record of the
same form, and the host compares them. This settles the announcement
mechanism that the version rule above left open.

The [record](../../../src/backend/access/lakehouse/core/anvai-io-contracts/src/support.rs)
names a build and lists complete profiles, each with its exact scan unit
versions. It has no wildcard, range or default.

| Part | Who fills it in | What it says |
| --- | --- | --- |
| Loaded library, `support_record()` | The source code, at compile time | This code can run it |
| Release manifest | The release, with links to its receipts | This build was tested |
| `admit` | The host, before dispatch, grants, resolution or I/O | Both name the same build, profile and version |

A library cannot hold its own digest. It carries the source commit and a
digest of the build settings, and the manifest maps both to the digest
of the binary. The release build passes them in only for an unchanged
tree. Any other build has no identity and supports nothing. The identity
does not prove where a build came from. Signing stays with [06a][m06h].

One commit can give different binaries. The settings digest must cover
at least the target triple, the Cargo profile and features, the toolchain
version, the compiler flags and the native libraries linked in. A library
built against PostgreSQL also needs its major version and build flavor.
The exact encoding is open. Settle it, so that a consumer can compute the digest
from the listed settings, before any release passes an identity in. That
release build must also check that the record it gets back names it.

The list of this library is empty, since no executor for scan units
exists. Add an entry only together with the tests of that profile. No
release build passes an identity in yet, no manifest holds a record, and
SQL, C and Python do not expose one. Admission replaces none of the
[six checks](#scanunit-v1) and grants nothing.

[switch06h]: 06e-lake-io-transition.md#switch-checklist

### ScanUnit v1

The record lives in the contracts crate, which has no clock, digest or
key. It follows the run input and signed release records
([01d](01d-run-input-foundation.md)): strict JSON, and a tag over the
exact bytes that were sent. Nobody re-encodes a unit in order to check it.

A unit travels as two values, its JSON bytes and its tag. The tag covers
the ASCII label `anvai-lake-io/scan-unit/v1`, one zero byte, and then those
JSON bytes. The minting host chooses the tag algorithm. The JSON object has
these members. All of them are required, and only `predicate` may be null.

| Member | Type | Meaning |
| --- | --- | --- |
| `version` | number | 1 |
| `audience` | string | The enrollment that may execute the unit |
| `statement` | string | Statement or job ID |
| `epoch` | decimal string | Attempt of that statement |
| `partition` | decimal string | Stable partition ID within the statement |
| `input` | object | One complete `RunInput`: table, snapshot, schema, metadata witness, grant generation, and `field_ids` as the projection in output order, which may be empty |
| `predicate` | string or null | SHA-256 of the exact predicate evidence bytes, in lowercase hex |
| `inventory` | string | SHA-256 of the ordered inventory, in lowercase hex |
| `tasks` | decimal string | Number of tasks in that inventory |
| `max_files`, `target_file_bytes` | decimal strings | The tile limits |
| `start`, `end` | decimal strings | Half-open task interval |
| `expires_at_ms` | decimal string | Expiry in Unix milliseconds |

Decimal strings are canonical unsigned 64-bit integers. Unknown, duplicate
and missing members refuse. So do a zero `max_files`, a blank `audience`
or `statement`, and an interval that is empty, reversed or past `tasks`.
An `input` without a snapshot refuses too, because an empty table has no
task and so no unit. The JSON takes at most 1 MiB. The tag takes 1 byte to
8 KiB.

The inventory digest covers the ASCII label
`anvai-lake-io/scan-inventory/v1`, one zero byte, and then these values:

1. The 16 bytes of the table UUID, the snapshot ID and the schema ID
2. The number of data tasks, and for each in plan order its path, manifest
   size and effective sequence number
3. The number of delete files, and for each in plan order its path,
   manifest size, effective sequence number, content offset and content
   length

A path is its UTF-8 byte length followed by its bytes. Every number is 8
bytes, two's complement, most significant first. An absent offset, length
or size is -1. The delete files are the plan's own list, taken from
manifests. The digest does not say which rows or files they affect, since
some of that is known only after they are read.

Predicate evidence travels beside the unit, not inside it. An executor
makes these checks in order, before it requests any data or delete file:

1. The Authority port accepts the tag over the received bytes.
2. The bytes decode as version 1, and `audience` is this executor.
3. The Authority port confirms that `epoch` is the current attempt of
   `statement`, that the unit has not expired and that the grant is live.
   The host owns the clock, so an executor never compares the expiry with
   its own.
4. The evidence it received matches `predicate`, and none came when that
   is null. Projection and evidence bind to the pinned schema.
5. It holds an inventory it trusts: one exported by the same host, or one
   it derives from `input` and the checked evidence. That inventory's
   table, snapshot, schema and metadata witness equal those in `input`,
   and its digest and task count equal those in the unit.
6. `start` and `end` lie on the tile boundaries that the limits give for
   that inventory.

Before dispatch, the minting host refuses a set of units unless its
intervals cover every task exactly once ([01k](01k-execution-decision.md)).
That check sees one scan at a time. A statement with several scans must
also keep partition IDs distinct across all of them, which stays with the
host.
Row order and the retry policy stay with the host.

### Admission port

The port extends `ReaderAdmission`. `new` and `funded` keep their meaning.
A credit has one of three classes: `Output` for retained batches,
`Execution` for buffers of a running read, and `Retention` for optional
cached bytes.

* **Reserve** names a class and a number of bytes. It answers at once,
  with a credit or with a refusal that leaves nothing allocated. An
  `Output` credit takes one batch slot as well as its bytes. A request for
  zero bytes succeeds without asking the host, though `Output` still needs
  a free slot.
* **Shrink** offers back part of a credit once the exact size is known. It
  never grows one, and it answers with the bytes returned, which may be
  zero. PostgreSQL's ledger releases whole grants only, so a credit held
  there keeps its full charge until release. That can refuse work that
  would fit, and never admits too much. Only a sole owner can shrink,
  since other owners may rely on the full charge.
* **Release** happens once, when the last owner of the credit is dropped,
  on any thread. For a batch that is the last of its buffers.
* **Evict** asks a consumer to give back bytes it does not need. The
  consumer answers with the bytes it released, which may be zero. Nobody
  waits for it. Eviction names no class and reserves nothing, and a
  reservation never starts one by itself. A host may evict before it
  answers a reservation, through a weak handle to the admission it funds.
  It keeps the owner of that handle while any clone is in use. Otherwise
  it can still answer, but no longer evict.
  A consumer must not wait and must not evict again. It must not reserve
  either if the host evicts, and nobody reserves while holding a lock that
  a consumer takes.

**2026-12-30 · Eviction snapshots.** In the Rust admission port,
create the list on first registration. Skip the lock for zero bytes.
For other requests share the current list under the lock, then
visit live targets oldest first after releasing it. Registration
copies the list only while another reference still holds it.

Exercise two concurrent evictions in the same callback. Neither
snapshot keeps a later target alive. A replacement registered
during those evictions joins the next round. Check that a panic
releases its snapshot and leaves admission usable. This does not
enable a consumer or change the host's eviction policy.

Until a host funds them, `Execution` and `Retention` refuse every request
for more than zero bytes. Nothing in the Reader reserves these two classes
yet. Once it does, it maps a refusal to `Unavailable` for its caller.

`Output` stays in `ReaderAdmission`. In PostgreSQL the other two go to the
[21a](21a-instance-ranges.md) ledger through `CreditOwner`. A helper thread
spends credit that the backend thread reserved before it started.

### Order of work

1. Values and the read root move down, pins move to the contracts crate,
   and the F1, F2, F5 and F6 vectors become fixture files.
2. The internal ports replace the remaining upward references.
3. The embedded Reader executes ScanUnits, and both hosts use the
   admission port.
4. The files move to `anvai-io-reader`. `pgdatalake_core` keeps the old
   paths as re-exports. SQL and the C header do not change.

### F1 portable delivery expectations

2026-12-31 · The [F1 input](../../../src/backend/access/lakehouse/core/pgdatalake-core/tests/fixtures/reader-f1-v1.json)
sets out a cross-major C Stream test. Its [fixture checks](../../../src/backend/access/lakehouse/core/pgdatalake-core/tests/reader_f1_contract.rs)
use the recorded F6 identity, duplicate nullable fields, two batches
and eight lifecycle traces. Stream permits and retained arrays have
independent lifetimes. The [native replay](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_task_tests/embedded_cache/recorded_sessions.rs)
checks batch boundaries and all three projected columns through both
recorded routes. No C Stream import, second Arrow major, binding
or release is enabled. Actual cross-major execution remains open.

### F2 evidence by clause

2026-12-31 · The [F2 acceptance vector](#frame-acceptance-vectors) holds
several claims with different gates. "Workers verify against the leader's
export" names two stages: the plan that workers import today, and
ScanUnits that they may consume later. Only the second is a unit check.

| Clause | Evidence | Still open |
| --- | --- | --- |
| Encoding, decimal strings, 64-bit limits | Portable v1 inputs in the contracts crate | None for v1 |
| Each refusal before any payload request | One synthetic Rust host with a request record | An executor and an independent recorder, Group 5 |
| PostgreSQL workers use the leader's plan and ask no catalog | The [foreign](../../../src/test/lakehouse/fixtures/fdw-parallel-check.py) and [managed](../../../src/test/lakehouse/fixtures/managed-parallel-check.py) fixtures. A commit between the leader's plan and the workers' opens changes neither rows nor files | A managed table with staged changes, whose leader exports later, and a restarted Gather |
| PostgreSQL workers execute ScanUnits | None | Blocks the Group 8 release |
| The same unit on another executor | Two synthetic hosts in one process. The [kit](reader-conformance.md) carries the table's bytes and both units, written without the Rust crates | Two real executors, Group 5 |

A worker imports the plan from memory that its leader wrote. It refuses a
plan with incomplete preferences or scope, or with a task it cannot read,
before any request. It does not authenticate the plan and does not
compare it with a digest. That memory belongs to one statement of one
server, which is why this export never replaces a tagged unit between
hosts.

### F5 evidence by clause

2026-12-31 · Every clause of the F5 vector has a portable input with its
steps in the [replay guide](reader-conformance.md), and a Rust test host.
Real reads use the table in `scan-unit-table-v1.json`. No clause has run
with the admission port of a real host. That is the work of
[Group 4](#revised-delivery-order).

The rows marked † are tested only with the default `host-integration`
feature. For them the embedded profile has no evidence yet.

| Clause | Input and test | Still open |
| --- | --- | --- |
| A refused reservation leaves zero tracked bytes | `reader-f5-v1.json`, [admission port](../../../src/backend/access/lakehouse/core/pgdatalake-core/tests/admission_port.rs). A refusal changes no balance | Embedded Rust and PostgreSQL hosts |
| A slice keeps the charge of its batch until dropped † | `reader-f5-f6-v1.json`, [recorded sessions](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_task_tests/embedded_cache/recorded_sessions.rs), through a real read | The same hosts |
| A copy is reserved before it is made, and the batch counts once after the last reference drops | `copy` in `reader-f5-output-v1.json`, [funding](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/retained_batch/funding_tests.rs) | A host that copies, such as a Frame operator |
| A sort over `N` retained batches reports a bound of at least their capacity | `sort` in the same file, 16 batches, peak 4,352 bytes. The test reads the peak from the Reader's admission owner | A host that keeps Reader batches and reports this bound in its own Admission port evidence |
| Retained output never reaches the 21a ledger † | `reader-f5-ledger-v1.json`, [instance owner](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance_tests.rs) on Linux, with a full and an idle ledger | The PostgreSQL port |
| Helper threads never contact the ledger owner † | `reader-f5-helper-v1.json`, [helper output](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/helper_output_tests.rs) on Linux. The helper knows the owner's address, and the owner counts its connections | The PostgreSQL port |

### F6 evidence by clause

2026-12-31 · The same holds for F6, and all three rows need the
`host-integration` feature.

| Clause | Input and test | Still open |
| --- | --- | --- |
| No nested runtime panics | `reader-f6-nested-v1.json`, [recorded sessions](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_task_tests/embedded_cache/recorded_sessions.rs). Two pulls inside a runtime refuse without a grant or a request | Embedded Rust host |
| No backend call occurs on a helper thread | `reader-f6-probe-v1.json`, [scan helpers](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/ffi/scan_helpers_tests.rs). The host's interrupt probe marks any call from another thread. The ledger half is under F5 | PostgreSQL's own interrupt check, which C code supplies |
| Cancellation during a fill ends the scan with a cancellation error and releases its reservation | `reader-f6-v1.json` and `reader-f5-f6-v1.json`, [recorded sessions](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_task_tests/embedded_cache/recorded_sessions.rs), on both bindings and before the origin replies. Two pulls return the same error | Both hosts |

`reader-f5-helper-terminal-v1.json`, `reader-f6-refund-v1.json`,
`reader-f6-failed-open-v1.json` and `reader-f5-f6-delivery-v1.json` cover
recovery beyond these clauses. The refund and failed-open cases read a
four-file table that exists only in the Rust tests.

### Reader vectors

**2026-12-28 · Groups 3–5 resumed.** The following checks extend
the December baseline. They leave host qualification open.

- **F2.** The ScanUnit v1 fixture covers both signed 64-bit snapshot
  limits. Check full unit and inventory bytes, decimal strings and
  refusal of a different trusted pin. This checks encoding. Proving
  refusal before object I/O still requires an executor and recorder.
  Regenerate the fixture from the unpacked workspace source archive
  and compare its bytes. This checks no installed binding.
- **F5.** A Rust test host sorts 16 one-row batches. It funds both
  retained output and sort reservations from one envelope. Verify
  that the Reader peak equals the original buffer capacities summed
  across inputs and that both charges drain after release.
- **F5 on Linux.** Check the retained output budget against the 21a
  test owner with and without headroom. Require unchanged ledger
  status through the last slice release. Check that a real execution
  reservation can exhaust credit and trigger a refusal. This leaves
  PostgreSQL port integration open. The core test target on Linux
  ARM64 needs the platform `c_char` buffer for its existing NUL
  diagnostic check. No exported signature changes.
- **Before the lease and authority ports.** Two buckets on one
  loopback endpoint share a cache owner, key, validator and content.
  Require a cold range per bucket and a conditional one-byte probe
  on each reopen. A separate catalog test changes the table location
  with the UUID fixed and expects refusal before the manifest list.
  Check that published streams report metadata versions 2 and 3.

**2026-12-31 · Guide links in each archive.** Run the existing
spec citation parser on the UTF-8 guide inside each candidate ZIP.
For relative Markdown links and definitions require the target
file or directory inside that same component. An adjacent checkout
cannot supply a missing file. The distribution test checks paths,
leaving anchors, external sites and literal command paths outside
this check.

**2026-12-31 · Recovery examples in the kit.** Include the
Linux helper terminal cases, partial grant denial and cancellation
during delivery in the [replay guide](reader-conformance.md).
Require the guide in the Reader ZIP to name every portable input
on the distribution test's independent list. Continue to compare
the bytes against both source archives.

**2026-12-31 · Independent seed replay.** Ship the existing
standard library generator alongside `scan-unit-v1.json` in the
[Reader kit](reader-conformance.md). Run it separately from each
unpacked archive. Compare every byte and check the signed snapshot
limits. This checks representation only. Consumers still need an
independent source of authority.

**2026-12-31 · Two scans in one statement.** Check two orders
of the same projected fields against the same trusted inventory.
Each scan must cover the planner tiles by itself. Combining the
projections into one coverage check must fail with `mixed_units`.
The synthetic host also rejects a partition ID shared across
scans. Dispatch only after both checks pass. Change one ID and
verify the four sends in input order. Then move the second scan's
cut inside a tile and verify zero sends again. This exercises a
minting host in tests only.

**2026-12-31 · Retry observations.** The [retry test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_task_tests/embedded_cache/scan_inventory/authority/retry.rs)
compares ten attempts with the [portable host input](../../../src/backend/access/lakehouse/core/pgdatalake-core/tests/fixtures/scan-unit-host-v1.json).
Record the refusal, live checks, tile ends, metadata requests and
transitions between payload files. Wrong enrollment and revoked
grants stop before observation. A mismatched projection, changed
inventory or incorrect cut must stop before loading even the delete
file. The accepted original and renewal both read the equality delete
then the assigned data file. Other executors still need their own replay.

**2026-12-31 · Both tiles on a second host.** The [handoff test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_task_tests/embedded_cache/scan_inventory/authority/handoff.rs)
mints two units once and replays the same bytes on two synthetic hosts,
in opposite orders. An earlier test reads the second file through one
unit under a filter. This one reads both units of a set without one.
Both units are approved once. Each host checks that approval, plans for
itself and requests the payload of the assigned tile alone. Both return the same rows, and the two tiles
together equal an ordinary read, with its repeated values and NULL.
Both hosts run in one process.

**2026-12-31 · Remint on retry.** Use the current and new
attempts from `scan-unit-host-v1.json` on fresh recorded plans.
Reapprove the first assignment with only its epoch changed.
Require the same keys 11 and 12 and reads of the delete and first
data file only after planning. Pairing either approved unit with
the other epoch fails at the live check. Pairing the new bytes
with the old approval fails before that check. None of these
refusals reaches observation. With a fresh approval over an
inventory that changes the other file's sequence, require planning
but no tile iteration or payload reads. This remains one test
host with synthetic approval.

**2026-12-31 · Portable statement replay.** Use the
[kit instructions](reader-conformance.md) and
`scan-unit-statement-v1.json` to replay both scans above. The
assignments reuse the dispatch example's unsigned decimal strings.
Check byte equality with both source archives.

**2026-12-31 · Dispatch without the planner.** Keep the two
dispatch and statement inputs in the contracts crate. Its isolated
test fixes the expected claims, 14-file inventory digest and all
eleven recorded ends. Check every refusal, number of ends consumed
and statement dispatch outcome with those facts. The core test
independently reconstructs the inventory and computes the ends
with the planner. Both call the same test module. This adds no
dependency or execution capability. The
[kit paths](reader-conformance.md) remain unchanged.

**2026-12-31 · Single source for replay.** In each source
archive, require exactly one crate test fixture for each portable
JSON input and the seed generator. Check its expected location as
well as byte equality with the kit. A stale copy at the previous
path could otherwise feed a different test after a later update.

**2026-12-31 · Reused name before assignment.** On a pin
with only schema 1 retained, field 17 now has the former name
of field 7. Bind the score comparison to field 17. Raw manifest
bounds alone would discard the first file. Compare the recorded
inventory with an independent manifest walk using the predicate.
Both must retain two tasks and the equality delete.

Approve the narrowed assignment separately and require an
inventory mismatch before consuming any tile end or fetching
payloads. Accept the complete inventory and verify the single
cut at two. The existing read path resolves physical IDs at
open. The host retains responsibility for the exact residual.

**2026-12-31 · Portable F2 refusals.** The [kit](reader-conformance.md)
pairs the original ScanUnit v1 example with eighteen cases for
steps 1 and 2. Check the accepted example, empty tag, tag refusal
before version, audience or syntax checks, and each of those checks
with the tag accepted. Exercise both signed snapshot overflows,
a numeric snapshot and an overflowing epoch. Replay each against
the original bytes. This fixture assigns the host's answer and
tests no clock, live grant or object request.

**2026-12-31 · Six further opening cases.** Reject duplicate
versions even when both specify the same future version. A single
future version with an extra member reports an unsupported contract.
That extra member under v1, a duplicate input generation and an
omitted predicate each invalidate the unit. An explicit null
predicate is valid. Each of these cases calls the test host once.

**2026-12-31 · F2 record checks.** The 21 cases in
`scan-unit-checks-v1.json` test steps 4–6 on the v1 example with
an accepted tag. Keep the trusted inventory fixed and supply
evidence separately. Check the first refusal and the exact number
of synthetic tile ends read from task zero. Even the successful
prefix leaves the next end unread. This test has no live grant
check, planner, dispatcher or object access.

**2026-12-31 · F2 dispatch sets.** Replay
`scan-unit-dispatch-v1.json` against the 14-file example.
Recompute the inventory and all 11 tile ends. A reversed but
aligned assignment consumes every end. Reject gaps, overlaps,
reused partitions and mixed epochs before taking any end.
Splitting at task three passes coverage and fails alignment on
the second end. These are local checks before dispatch.

**2026-12-31 · Further dispatch sets.** With the same 14
files, check five aligned intervals out of order. Accept after
eleven planner ends. Reusing a nonadjacent partition at the
last interval or dispatching no work must fail before any end.
A final split at 13 passes coverage but fails alignment on end
eleven. The twelve cases keep the same format. Require canonical
unsigned decimal strings for each assignment field. Only an
omitted epoch inherits the seed.

**2026-12-31 · F2 test host.** Use `scan-unit-host-v1.json`
with the two-file manifest fixture and one file per tile. The
fixture host remembers the exact tagged message of partition zero.
Even a wider interval aligned at both ends and a changed projection
that binds to the schema must fail the original tag check. Also
reject a changed tag, another enrollment, a newer attempt, expiry,
revocation, unavailable authority and a changed grant generation.
Check the origin record after each case. Planning has read metadata
and manifests. No delete or data request may appear yet.

Only the accepted case proceeds to ordinary visible preparation
and one matching tile. On two fresh plans read the equality delete
and the first file, check keys 11 and 12 and exclude requests for
the second file. These are two runs in one Rust test process with
host integration and synthetic authority. The test supplies no
production verifier, live grant, cross-executor proof or general
ScanUnit execution. The recorded Reader path stays unchanged.

**2026-12-31 · F2 bindings after approval.** Use
`scan-unit-bindings-v1.json` with the local test host. Keep
schema 0 pinned. Add field 19 only to the latest schema. Check
that a hint and projection using that field bind there, then
refuse both against the pin. Changing just the whitespace of
the evidence must fail the digest check. Refuse a stale witness
or a changed data sequence before taking a tile end.

For each case, approve its exact message independently and use
the current grant. Use the unit's limits to plan tile ends.
With two files per tile, the first end is two and a cut at one
fails. With one file per tile, matching evidence and the same
cut pass after one end. Check the recorder after every case.
Only the existing read control proceeds to load deletes and
read its assigned tile. This exercises the Rust fixture host
without changing the recorded Reader or activating an executor.

**2026-12-31 · Inventory key validity.** Include nulls in the
key sequence when comparing an assigned tile, both files or the
shared Puffin example. The recorded fixture also requires a
non-null key on every row including retries. Otherwise an extra
null row could disappear before the comparison. These checks
concern the fixture's known keys only.

**2026-12-31 · F2 pruned plan.** The recorded walk checks the
manifest list witness and schema pin. Bind the matching evidence
from the host fixture to that schema. On a second walk over the
same immutable objects, use the manifest planner with the bound
predicate. Only the recorded walk checks the witness. Expect three
physical rows, one task and the equality delete in the inventory.

Build two records from the writer inputs, one for each three-row
file. Approve each separately. The record naming the other file
must fail the inventory check without consuming a tile end. The
matching record must consume the end at one. Both walks and both
checks together read only catalog, metadata and manifests. This
is a planning test. The published Reader continues to refuse
prefiltered plans.

**2026-12-31 · Delete metadata after pruning.** The v1 inventory
does not encode delete kind or equality field IDs. Inspect the
pruned plan directly for exactly one equality delete using field
11. Do this before comparing the ordered inventory digest.

**2026-12-31 · F2 late filter.** In a separate Rust test, approve
each one-file assignment and check its live grant and evidence.
For each attempt make one recorded observation with the schema
pin and list witness. Validate the projection and compare the
typed hint with the bound integer offer for field 17 equal to 12.
Preview the matching tasks in order with `may_match`, keeping
the deletes. Require one equality delete on field 11 before
comparing digests. Use the preview for both digest and tile ends. With
room for two files the full tile ends at two and the preview at
one. Reject the wrong file before consuming an end. Neither check
may fetch delete or data payloads.

Only after acceptance pass the original unfiltered plan to
visible preparation with that integer offer. Require one of two
files selected, one assigned tile and reads of the equality
delete and first data file alone. Require keys 11 and 12. The
delete removes 10 and the host still has to filter out 11.
This exercises a single hint in a synthetic host. It supplies
neither general hint translation nor an installed executor.

**2026-12-31 · F2 ordinal after filtering.** Repeat the
late-filter test with 21 and 15. For 21 only the second file
remains. Verify its path, sequence 2 and manifest bytes at
ordinal zero. Require the projected schema with field 17 and
keys 20, 21 and 22. The equality delete at sequence 2 leaves
key 20 intact. The host still applies the residual predicate.

For 15 neither file remains. Require an empty dispatch with no
tile end and reject a phantom end. Reject either one-file
assignment as an inventory mismatch without polling even an
empty end iterator. Read no delete or data file in those cases.

**2026-12-29 · F2 tile boundaries.** The Rust test
`scan_unit_tiles` reads the `tiles` case in `scan-unit-v1.json`.
The generator uses 14 files in ordinal order, each at sequence 1,
and the first delete in the encoding vector. Recompute the inventory
digest in Rust. Replacing one path or changing the delete offset
must invalidate it even when the task count stays fixed.

At two files and ten bytes per tile, the portable planner must match
the eleven recorded tile ends. A missing size, a zero size and an
oversized file each get a tile of their own. Try each interior cut
in two units listed in reverse order. All thirteen pairs cover every
task once. At cuts 1, 3 and 13 both units must refuse for misalignment.
This tests records against a synthetic inventory. It supplies no
authority, manifest proof or evidence of refusal before object I/O.

F1 C Stream delivery, remaining fixture files, capability negotiation,
F2 execution, port coverage and the isolated build remain open. Follow
the [group exits](#revised-delivery-order) before extraction.

**2026-12-31 · Full local stream.** In the Linux test, use the
outer directory callback to hold the sole stream. Check three
inner opens against that owner. Grant denial must report the
denial. Cancellation during a successful grant must interrupt the
read. A current direct grant without cancellation must reach the
stream limit. No inner attempt may invoke its directory callback.
Return the outer directory error, confirm that its slot is free
and repeat. Keep the unrelated 11-byte output charged until its
own release. The test opens no real directory.

**2026-12-29 · Recorded Rust admission.** The existing v1
[validator checks](../23-reader-reuse.md#recorded-s3-data-validators)
apply to a supplied map with or without a separate limits policy.
Check that incompatible routes reach neither the metadata resolver
nor the directory callback. A denied grant still wins on this
interface. New profiles still need a separate capability check
before grant callbacks.

With a compatible route, change the live grant after the loopback
origin sees both manifest requests. Test revocation and a new grant
generation on direct and REST reads, first with cold manifests and
then with conditional one-byte probes. Require `PermissionDenied` and
`BindingChanged` respectively, no delete or data file requests, no
delivered stream and no outstanding stream or output charge. A fresh
authorized open must load the delete and return all five keys.
These checks exercise recorded runs. They leave the ScanUnit executor
and host capability advertisement open.

**2026-12-29 · The boundary before delete reads.** The F2 Rust
fixture builds a unit from the writer's inputs. Compare it with the
inventory that the statistics head derives from an unfiltered,
pinned manifest walk. Swapping the two data tasks or changing the
effective delete sequence must fail the inventory check even though
the file and row counts stay fixed. The recorder sees only catalog,
metadata and manifest requests through these checks. Opening the
ordinary Reader on the same plan reads the equality delete and both
data files and yields the five visible keys. The test uses the host
build and exercises no ScanUnit executor or worker dispatch.

On a recorded open, compare the enrolled Arrow schema before loading
deletes. Even a change confined to the field ID in Arrow metadata
must refuse without a delete or data request. With a valid projection,
F6 holds the equality delete GET on direct and REST opens, with cold
and warm manifests. Cancel while the stream permit is held. Require
interruption, no data requests and release of the permit before the
reply. A fresh open must still read the expected rows.

**2026-12-30 · F5 field and buffer lifetimes.** In both Rust
profiles retain a field reference and a column slice from funded
output. Drop the batch. The slice still holds the full buffer
capacity and blocks a second plan. Drop the slice on another
thread. The host grant, bytes and batch slot must all return.
Retry while the isolated field remains readable, then verify its
final release.

In the host build, project a repeated absent field through the
Parquet helper and detach its arrays. The cursor's augmented schema
and private delete field expire with the cursor. Both outputs share
one field, which can survive the projected schema and buffer grant.
This test exercises Rust components. Funding escaping field metadata
and qualifying the PostgreSQL host remain open.

**2026-12-30 · F2 delete ranges.** In both Rust profiles change
only the Puffin delete length in the tile fixture. As with a path
or offset change, require an inventory mismatch before the check
consumes any tile end. The original unit consumes all eleven.

In the host test, replace the delete entry in a copy of a prepared
plan with a synthetic Puffin descriptor. Compare the statistics
head with the contract writer given the offset and length directly.
Changing either value alone must change the digest and preserve
the scan facts. A negative offset or length must leave the scan
record absent. The setup prepares the original equality delete.
This test covers the mapping after planning. It does not read a
Puffin payload, execute a unit or establish a request count for
executor refusal.

**2026-12-30 · F2 data sequences.** Changing the first data
sequence from 1 to 2 preserves all eleven tile ends in both Rust
profiles. Require inventory refusal before consuming the first end.

In the host fixture, the same change to a copy of the plan places
the file at the equality delete's sequence. Only strictly older
data qualifies for that delete. The pin, two files and six recorded
rows stay fixed. Reject the changed inventory while the request log
still contains only catalog and metadata reads, including manifests.
The original plan passes and the ordinary Reader returns the five
expected keys in order. These checks exercise the record contract.
ScanUnit execution remains unqualified.

**2026-12-30 · F2 evidence and schema.** In the host fixture
use a typed pruning hint as synthetic evidence. A trailing space
changes the digest while preserving the predicate on the parent
schema. The original bytes match the record, but the hint cannot
bind on the pin that dropped field 11. Projecting that field also
fails there. Check both before any payload request. The ordinary
Reader can still use field 11 for an equality delete and return
the five visible keys from field 17. These separate checks define
no evidence encoding or executor.

**2026-12-30 · F2 schema evolution.** Rename field 17 and
reuse its old name, type and nullability for field 19 in the
current schema. Keep the same snapshot and manifest list. A
synthetic hint with the new spelling matches its digest and binds
on the current schema. Neither that hint nor field 19 binds on
the pinned schema. Check the field IDs in the Arrow metadata and
require no delete or data request before these checks. The ordinary
read of pinned field 17 still returns all five keys. This Rust host
test exercises no ScanUnit executor.

**2026-12-31 · F2 manifest identity.** Exchange the data and
delete descriptors in a manifest list. Both encodings yield equal
scan plans and ordered inventory digests. The recorded planner
must reject a stale witness at the list before requesting either
child. Against the live plan's witness, a unit for the other list
must fail with `PinMismatch` before consuming a tile end. Check
that the matching unit passes before the ordinary read loads the
delete and returns five keys. This Rust host test runs no executor.

**2026-12-31 · F2 shared Puffin file.** Plan a v3 snapshot
with two data files and a vector for each in a single Puffin
object. Build the expected inventory from the fixture inputs.
Change only the second offset or only the first length in the
record. Keep the witness, paths and counts fixed. Each stale
record must return `InventoryMismatch` before consuming a tile
end. The exact record consumes the end. Check the independent
request recorder for metadata only through these checks. Then
the ordinary Reader must apply both vectors and return keys
10, 12 and 21. This tests the contract against a real plan.
The embedded executor remains open.

**2026-12-30 · F5 and F6 local acquisition.** In both Linux Rust
profiles cancel a recorded open inside the directory callback while
it holds the only stream slot. Return an acquisition failure from
that callback. Interruption must win and the slot must be available
to a fresh attempt. Without cancellation, require the same callback
failure to reach the caller. Both opens must leave an independent
output reservation of one batch and eleven bytes intact through its
own release. This fixture opens no directory and exercises no host
runtime dispatch.

**2026-12-30 · F2 encoding limit.** The v1 encoder borrows the
claims and checks the remaining byte count before appending each
piece of JSON. Limit growth requests to the fixed label plus
1 MiB of JSON. No tag callback runs on overflow.

Round-trip a statement with a multibyte character and an escaped
quote at exactly 1 MiB. Reject one more byte inside the encoder.
Keep the wide field list and independent v1 byte vectors as controls.
This changes no record or execution version.

**2026-12-30 · F2 message storage.** Encode the JSON after the
fixed label in one buffer. Give the host that complete message for
signing and expose only the JSON suffix on the wire, with its tag
alongside. On receipt check both lengths before forming the message.
Use the supplied JSON buffer if the label fits in spare capacity
and the allocation is within the message limit. Otherwise copy the
received bytes once, even for a unit that is never opened.

On every open pass the same stored bytes to the host before decoding.
Test the backing addresses through signing and two opens of minted
and received records. Preserve the independent byte vectors and the
host's authority over every attempt.

**2026-12-30 · F2 scalar text.** Read the eight decimal strings
and the inventory and optional predicate digests from the JSON
parser's borrowed or temporary text. Reject decimals longer than
20 bytes before parsing. Check the same canonical spelling after
unescaping, including leading zeroes and lowercase hex. Write
each digest from a fixed 64-byte array. Test a parser that lends
temporary text and JSON with escaped digits. The parser can still
allocate scratch for escapes. The tag still covers the original
bytes and the v1 limits and refusal codes stay in force.

**2026-12-31 · F2 tag storage.** A short tag may arrive in a
large host buffer. On receipt and after signing, check the length
first. Keep the supplied vector if its capacity is at most 8 KiB.
Otherwise copy just the valid tag. Test two bytes in buffers at
the capacity limit and one byte above it, then check the bytes
seen by the host on open. This bounds retained tag capacity and
leaves caller scratch outside the bound.

**2026-12-30 · F5 repeated fields.** During visible plan preparation,
the Rust Reader resolves each projected ID against the selected schema.
The first occurrence builds an Arrow field. Later occurrences in the
same projection refer to that field, including its name and metadata.
A fresh projection resolves its own fields. Preserve output order,
nullability and the first error. Exercise a repeated date and decimal
in both Rust profiles. This avoids duplicate field bodies at the cost
of larger temporary lookup entries. Charging fields that survive
buffer release remains open.

**2026-12-30 · F5 transport lookup.** During Rust visible admission,
index the smaller of the requested ID list and the pinned schema.
For a narrow projection keep one entry per distinct requested ID.
An empty projection skips indexing. Report unsupported, absent and
invalid fields in request order on either path.

Test three slots on 1,008 fields and 1,024 IDs on two fields. Both
lookups hold two entries. This bounds the entry count only. The map
and surviving Arrow metadata still need funding.

**2026-12-30 · Recorded projections.** During recorded Rust
admission, borrow the signed 32-bit field IDs from the run input.
Widen on lookup and when checking whether the projection covers
a pruning term. Direct reads keep their 64-bit IDs until validation.
Both use the same transport schema and membership checks.

Compare empty, narrow and repeated projections and the largest
positive signed 32-bit ID. A wider direct ID cannot name a valid
field by its low bits. Nor may such a hint match a recorded ID.
The lookup and surviving Arrow metadata still need funding.

**2026-12-30 · F2 tile progress.** After checking the trusted
inventory, consume planner boundaries from task zero through the
unit's end. Refuse a zero-width, reversed or over-limit tile with
`MisalignedInterval`. Stop at the first tile that skips the start
or end. Leave later boundaries unread. The caller must still derive
the actual boundaries with the portable planner, including the byte
target and the rules for missing or oversized files. These prefix
checks cannot detect every incorrect subdivision.

Check all intervals and subdivisions of six tasks under file limits
of one, two and six. In both Rust profiles remove the first boundary
from the fourteen-file fixture. The first merged tile exceeds the
file limit even though the digest and final end match. This exercises
the record checks only. ScanUnit execution remains open.

**2026-12-30 · F2 dispatch cuts.** A minting host can use
`check_tiled_coverage` for one scan. If both partition IDs and
task starts strictly increase, check coverage in place. IDs may
have gaps. Otherwise reuse one vector of references to sort by
partition for uniqueness and then by task interval for coverage.
Check the common binding against the trusted inventory before
reading any tile ends. Consume the complete planner output once.
Each unit must finish on a boundary and the last boundary must
exhaust that output. For zero tasks require no units and no ends.
The caller retains its dispatch order.

Exercise reversed pairs at all thirteen cuts of the fourteen-file
fixture in both Rust profiles. Even with exact task coverage the
three interior tile cuts must fail. The host supplies the planner
output for these limits and enforces statement-wide uniqueness.
This adds no dispatch, authority check or executor.

**2026-12-30 · Ordered assignments.** Test IDs 0, 7 and the
unsigned 64-bit maximum in task order. Require no reference
vector allocation, and still refuse an interior cut. Reverse
the units to exercise sorting. Keep the tasks ordered and repeat
the first partition ID at the end. Reject it before reading any
tile end.

**2026-12-30 · Manifest byte targets.** Stop consulting file sizes
as soon as the tile reaches the target or an oversized first file
fills it. A file that would exceed a partially filled tile can
still be inspected again when planning the next one. Preserve
unknown lengths, file limits, overflow handling and boundaries.

Use the same lazy iterator for published Rust tiles and the F2
manifest test. Keep both data files and the equality delete fixed.
At the combined size the two files belong together. A cut between
them must fail. Reduce only the target by one byte and accept the
cut. The recorder still sees no delete or data request before the
ordinary Reader control. No executor or scheduling change.

**2026-12-30 · Visible compaction.** For a Rust visible read,
count distinct requested fields, including absent ones, before
adding private keys. Empty and unique projections need no repeat
lookup. On the first visible pull with repeated fields, record
the first output slot for each projected column in a table sized
by decoded width. Reuse the positions across batches. Check the
logical type before sharing a compact array within one batch.

The cursor keeps an optional boxed slice header. Its lookup holds
no arrays and remains outside retained payload credit. Test empty,
reordered and repeated projections and consecutive batches.

**2026-12-30 · F2 inventory counts.** For data tasks and delete
files, check that the reported count fits a signed 64-bit integer
before writing that count. Require exactly that many entries.
Refuse a short list or the first excess item as `InvalidInventory`.
Never emit that excess item. Finish checking the data list before
even constructing the delete iterator. Conversion can read entries.
Discard the streamed prefix on any refusal. Exercise both errors
on each list and keep the v1 byte vectors unchanged.

### Where the work stopped (2026-12-22)

The owner stopped this work after its first wave, so that the
[release trains](../12-roadmap.md#frozen-tracks) come first. This account
records the baseline before the [restart](#reader-vectors).

**Done from step 1.** Storage has its own identities and value imports
(#571), the run records are in the contracts crate (#572) and the read root
is a module (#574). Admission of a published plan, `open_for` and the
inventory have moved as described above. The ScanUnit record (#578), the
admission port (#582) and tests of finite work over tiles (#585) landed too.
So did direct imports of shared types, with the claim records in their own
module `publication_claim` (#581). No host mints or executes a unit, and the
Reader reserves only `Output`.

**Left from step 1.** *Superseded on 2026-12-31 by the lists of evidence
for [F2](#f2-evidence-by-clause), [F5](#f5-evidence-by-clause) and
[F6](#f6-evidence-by-clause).* Only the ScanUnit record has a fixture file. The F1
vector has nothing to run against until a C Stream port exists. The rest of
the F2 vector needs an executor. The F5 and F6 vectors are Rust tests, and
two F5 tests are missing: the bound on double charging for a sort over
many batches, and one that shows directly that retained output never
reaches the 21a ledger.

Three of the code moves listed under [module order](#module-order) are still
to be made: the catalog request meter, the memory report and
`cache::clear`. Two value types also have to move down, and nothing above names them:
`ReadInterrupt`, which `memory` takes from `storage`, and
`JoinPruningStats`, which the read binding takes from the published reader.

**Links that still point back.** By a text scan of the code without tests,
with `host-integration` on, 12 links that start in a Reader module break the
module order or name a host module, in 35 places. Without the feature 8 of
them remain, in 19 places. A place is one name, counted for the module that
defines it and not for one that re-exports it. Links among host modules are
left out: those modules stay in `pgdatalake-core`, so they do not block the
split.

Such a scan misses links made through method calls, doc links and test code.
The Reader's tests also name `scan_helpers`, `session`, `managed_delete`,
`snapshot_write` and `ffi`. Compile the split on a throwaway branch before planning the move.

| From | To, with the number of places |
| --- | --- |
| memory | `reuse` 9, `cache` 1, `storage` 1, `ffi` 1 |
| storage | `cache` 3, `reuse` 1 |
| cache | `reuse` 3 |
| catalog | `reuse` 7 |
| reuse | `scan` 3, `ffi` 1 |
| parquet | `scan_helpers` 3 |
| read binding | published reader 2 |

With them 11 Reader modules form one loop, or 6 without
`host-integration`. The published reader and the read binding form another.

**Preparation, 2026-12-23.** The owner lifted the freeze for a trial of the
split and for one preparing change, for review and not as a restart of the
track. The trial compiled the Reader as its own crate: loops inside one
crate do not stop it, only links to host modules do. The change has three
parts:

* The host passes the marker store when it attaches a memory table, and the
  published address has its slot in `reuse`, as [Internal ports](#internal-ports)
  asks.
* Commits, publication lookups and staged Parquet generations are the traits
  `CommitCatalog`, `LookupPublication` and `StageGeneration`, because a crate
  cannot add methods to another crate's types. Rust callers import the trait.
* The Avro manifest encoder is `manifest::encode`. The old paths in
  `snapshot_write` stay.

The scan that produced the table above, run again on this change, finds two
of its links gone, both to `ffi` and one place each. Both existed only with
`host-integration`: the store call carries that gate, and `reuse::instance`
is compiled only with the feature. So 10 remain, in 33 places, and without
the feature the scan finds the same links as before, 8 in 19 places. No
Reader module names `ffi` outside its tests.

**File batch, 2026-12-23.** The owner lifted the freeze for one more link,
the one from `parquet` to `scan_helpers`. `ParquetRows::next_batch_parts`
returns the parts of a batch and calls the reservation step it is given. The
scan helpers build their `FileBatch` from them, as
[module order](#module-order) asks. The scan now finds 9 links in 30 places,
and without the feature still 8 in 19. No Reader module names a host module
outside its tests. Everything else stays frozen.

**Converted columns, 2026-12-24.** The owner lifted the freeze for one more
step. `ffi` declared `parquet::ColumnViews` to be `Send`, because only `ffi`
may contain unsafe code. Rust refuses that for a type of another crate. The
type now belongs to the scan helpers, the only code that sends it to another
thread. Parquet returns the plain columns in `BatchParts`. The link counts
stay as they were.

**Table reader, 2026-12-25.** The owner lifted the freeze for one more step.
`CatalogClient` in `session` held two jobs: to find, load and plan a table,
and to write one. The first is Reader work, so it is now `TableReader` in the
module `table_reader`, with `host-integration` like `session`. It alone knows
the order in which a walk asks the statement, the planning cycle, the answers
the backend kept and the catalog, and when it must ask once more.

* `CatalogClient` keeps its public methods and holds a `TableReader`.
* Planner statistics take their plan from `TableReader::plan_statistics`.
  Composing and remembering them stays in the host.
* A batch of lookups hands each answer over through `PendingLookup`.
* Planning a retained observation has moved out of `reuse`.
* #590 had made `reuse` compare its limits with constants of `ffi`. The
  checks are now in `ffi`, so again no Reader module names a host module
  outside its tests.

The scan of links that point back, run again: 10 links in 37 places on the
base, which #590 and later changes had raised, and 8 links in 31 places now.
Without the feature it still finds 8 in 19 places. `session` and
`catalog_batch` named `reuse` in 61 places and now name it in one.
Everything else stays frozen.

**Prerequisites recorded in December.** The
[Reader vectors](#reader-vectors) now cover bucket isolation,
catalog location and stream format version.
The executor and version negotiation remain unimplemented. *(2027-01-01: the
[support record](#support-record-v1) compares versions. The executor remains
unimplemented.)*

* `scoped_data_authority` puts the bucket into the identity of the range
  cache. Preserve the two-bucket check when introducing `RangeLease`.
* `PreparedReadPlan::prepare` loads delete files before it applies tile
  coverage. A ScanUnit executor must make its six checks before that load,
  so planning needs a split there.
* An executor derives the tile boundaries from the limits in the unit. It
  also has to bind projection and evidence to the schema, which the record
  cannot do.
* Follow the [version rule](#scanunit-execution-versions). A build
  announces its versions with the [support record](#support-record-v1).
* Keep the Rust location and format checks alongside the SQL fixture
  and embedded example when implementing the Authority port.

### Port fixtures in the workspace

The Rust tests replay `reader-f5-v1.json` and `reader-f6-v1.json`
from the core test fixtures in the workspace archive.
Both are version 1 test inputs. They advertise no runtime capability.

- For F5, reserve 11 bytes of output, 19 of execution and 30 of
  retention against a 60-byte host pool. Refuse another 30 output
  bytes without increasing the peak. Drop retention and retry that
  request while keeping execution credit. Output peaks at 41 bytes.
  Release everything and require full capacity again.
- Repeat F5 with another thread holding the last reference to the
  11-byte output credit. Refuse 11 more execution bytes with both
  other charges intact. After that thread releases the output, refuse
  12 execution bytes, accept 11 and recover all 60 after final drop.
  Check the three balances, output slots and peak in both Rust profiles.
- For F6, use the same pinned table and projection on the direct and
  REST bindings. Hold a conditional data range at the loopback store.
  Cancel with the stream and range charged. The read must return
  interrupted and release capacity before the reply. A fresh attempt
  must read both files and return the expected keys. Check catalog
  traffic separately on each route.

**2026-12-31 · Nested F6 calls.** On the recorded direct
and REST bindings, refuse admission inside Tokio before calling
the grant provider. Open a stream outside Tokio. Use
`reader-f6-nested-v1.json` to pull twice inside the runtime
and once after leaving. Require the same unsupported error each
time, no completion, no more grants, requests or range charges
and no surviving stream or output charge. A new stream must
return all five keys. This exercises Rust host integration only.

**2026-12-31 · Local F6 admission.** On Linux in both
Rust profiles, hold one 11-byte output reservation and open
a local assignment in an entered Tokio runtime. Require the
unsupported error without calling the host for a grant or
directory. Leave the runtime and retry. The grant callback
sees no stream. The directory callback sees one, then returns
a controlled failure. The original output reservation must
survive both refusals. Drop it and check the final balance.
No directory or table access is needed.

**2026-12-31 · F5 ledger exclusion.** In the Linux host
test, use `reader-f5-ledger-v1.json`. Fill the 1 MiB instance
ledger with one execution grant and refuse a one-byte probe.
Separately retain two keys backed by 64 bytes. Keep the second
key in a slice after dropping its container. Check the entire
output charge until another thread drops the slice. Require
zero retained bytes and a peak of 64. Check identical ledger
status through the output operations. Release the execution
grant and repeat on an idle ledger. The one-byte probe must
now succeed and its release must restore the idle balance.

**2026-12-29 · F5 and F6 together.** With host integration enabled,
`reader-f5-f6-v1.json` extends the F6 case to two batch slots.
Hold a one-row slice of the first batch while canceling a conditional
range on the second file. On both bindings, repeat the pull and
require the same interruption with no new requests or completion
observation. Before the origin replies, check that the stream and
range credits have returned. The slice must still read as 12 and
keep the whole batch charged until its release on the other thread.
A fresh attempt checks both generations and returns all five keys.

**2026-12-31 · Cancellation in the delivery grant.** In
`reader-f5-f6-delivery-v1.json` reuse the two-slot case on the
direct and REST bindings. Observe each funding lease separately.
Keep the first slice and cancel when the live grant callback sees
both leases. Return a valid grant. The caller must get an
interruption and no completion. Only the retained slice may keep
its lease. Repeat the pull twice from inside the host runtime.
Require the same error without a fresh grant or more requests.

Check that stream and range capacity is back while the slice
still reads as 12. Drop the slice, verify the last lease has
gone and retry on the same owner with a fresh token for all five
keys. This covers the embedded Rust fixture.

**2026-12-31 · Validation grant on cancellation.** On warmed
direct and REST reads, cancel while the second batch is funded.
In that same delivery callback grant access, deny it or report a
new generation. Expect interruption, denial or binding change
respectively, including on repeated pulls. Require no completion,
new grant callback or additional requests. Only the first slice
may keep its charge.

Attach the original validation grant to another view of that
cache. With fresh read authorization and cancellation state,
reopen twice. A successful delivery grant followed by interruption
leaves probe skipping intact. Denial and generation change require
one conditional byte per data file on each reopen. A successful
probe cannot restore revoked permission.

**2026-12-30 · Finite stage cancellation.** Stop a two-worker stage
while the second tile waits for a range reply. Cancel the stage or
drop it, both with and without a one-value text slice from the first
tile. Before the reply require both workers and all range permits
back. The surviving label `0:3` must retain the original batch's
whole charge. Require full refund on release, then retry the plan
and check its rows. This exercises the Rust test host only.

**2026-12-30 · A grant changes during a range read.** Retain a
slice of the first file and hold a conditional range reply on the
second. On direct and REST bindings revoke access or advance its
generation before releasing the reply. The delivery check sees both
batch slots charged. Require `PermissionDenied` or `BindingChanged`
respectively. Release stream and range capacity and discard the
pending batch. Keep the first slice readable and charged until drop.

Restore access and pull again. Require the same refusal with no
new grant check, request or completion observation. A fresh attempt
must return all five keys. This tests delivery after the reply.
It does not require transport to interrupt a pending request on
grant loss.

**2026-12-30 · F6 pending range admission.** Hold five of eight
bytes, then queue requests for eight and three. With one slot both
wait for a slot. With three slots the first waiter holds the three
free bytes. Drop that waiter before wake or after wake but before
polling it again. Require the successor to wake when capacity permits.

Only the held request and its successor count as admissions. They
overlap only on cancellation during partial byte acquisition. Then
the peaks are two requests and eight bytes. Otherwise they are one
request and five bytes. Recover all slots and bytes. This checks the
Rust admission component in both profiles without a transport.

**2026-12-31 · F5 partial returns.** Fill the Rust host's
60-byte pool using the F5 fixture. A worker offers 11 bytes of
retention back. The test host takes whole ten-byte pages, so the
worker still holds 20 bytes. For each class in turn refuse 11,
accept 10 and drop the new credit. Check all balances, output slots
and the 21-byte output peak. Release the worker and recover the
entire pool after final drop. This grant policy belongs to the
test host.

These cases leave the other admission and runtime checks in place.
Passing them qualifies neither PostgreSQL helpers nor a release.

## Group 4 scoped S3 request accounting (2026-12-21)

A tile may yield many SDK calls, a cache hit may need only validation,
and a retry may issue multiple HTTP requests for a single range.
Charge at the existing scoped S3 HTTP service in
[08b](08b-io-cost.md#scoped-s3-attempt-events-2026-12-21).
Preserve one origin transport, one proof checker and one coalescing
policy. Keep the host outside signed requests and response validation.

```text
  Reader -> existing scoped store -> proof checks -> HTTP service
                    |                                      |
             coverage and reuse               one classified attempt
                                                   /            \\
                                     Reader diagnostics    bounded events
                                                                   |
                                                       host trace and ledger
```

Bind a fresh channel to the originating host trace before dispatch.
A clone carries that channel across threads. A pooled connection never
owns it. Host adapters may translate complete events into their ledger's
operation, status and byte fields. Choose a single recording source per
route. When the host connector already records the request, use Reader
events only to reconcile. Adding the snapshot or range operations to
either stream would double count. Never infer an owner from the worker
that finishes a request.

This implements the scoped read side of the Meter port. The existing
ObjectIo transport remains in charge of routing, credentials, integrity
and cancellation. A separate transport injection API would expose
signed messages and permit changes to the direct connection policy.
A synchronous host callback could block or unwind during cancellation.
Use a bounded nonblocking handoff instead. Backpressure invalidates
the comparison, without failing the read or requesting the object again.

The ProximaDB ADR-100 and ADR-102 D7 adoption gate still requires
TD-LAKEIO-3 trace propagation, complete reconciliation including
credential and lower-client traffic, and its own dependency promotion.
Keep the existing host defaults, C layout and Python snapshot intact.

## F6 recorded object runtime (2026-12-21)

An async host can have a working reactor and still deadlock a pull by
blocking the very thread that must drive it. Keep one synchronous worker
per active pull sequence, scheduled and bounded by the host. Let the
host choose a reusable Tokio runtime when it initializes its service.

```text
host worker outside Tokio       per-open RunReadOptions
  authorize, resolve, decode        | with_io_runtime
  open or pull ---------------------+
        |                           |
        v                           v
  scoped StorageIo.read ----> selected Runtime.block_on
        |                      request + cancellation timer
        +-- finish or drop --> release credits, return on caller
```

* Build a shareable `ReaderIoRuntime` from the host's Tokio builder with
  I/O and time enabled. Expose the runtime for other host work. Keep it
  alive across pulls and cancellation through the final clone, then
  initiate nonblocking shutdown even on an async thread. No Reader pool,
  per-pull construction, ambient selection or raw handle. A handle alone
  cannot drive a current-thread reactor and a bare runtime may lack a
  timer. Hosts must keep clocks running and bound any blocking work.
* Attach the selection to the open's private cancellation context.
  External clones still signal the same cancellation flag. The Reader
  checks for an entered runtime before recorded admission and pull and
  again before driving object futures. Never call a host grant or resolver
  from a spawned transport task. Preserve cancellation polling, range
  limits, validation, per-handle authority and the single attempt meter.
* The selection covers recorded storage reads including metadata,
  manifests, deletes and data. Keep scoped S3 clients off the process
  connection pool on this route. An idle socket belongs to its reactor.
  Keep the normal transport within a scan and the existing immutable
  cache rules across opens. The REST pointer lookup retains its private
  runtime and explicit socket shutdown. Native resolution stays with the
  host. No option means the existing blocking path, including PostgreSQL
  and Python. No change to writes or any ABI.

Gate with a signed held fill, cancellation and fresh retry, exact rows,
caller-thread grants, accounting, nested entry refusal and last-owner
drop. ProximaDB TD-LAKEIO-4 still owns scheduling decode via Spawn,
host budgets, shutdown and integration qualification. Group 5 extraction,
release vectors and matched cold/warm performance and cost remain open.

### Scheduling after the runtime port

One host can run several scans on the same executor. The host owns
capacity and shutdown. A library-owned pool per scan or wrapper would
multiply threads across concurrent queries. A single queue for blocking
pulls, decode and I/O progress can deadlock if all workers wait for the
next batch or free output credit. Use distinct budgets for active CPU
work, in-flight ranges and retained output. A stalled consumer must
release its CPU lane between pulls or occupy an explicitly admitted
stream worker. Never wait for a downstream task on the last lane it needs.

The next Spawn port should accept an owned, bounded Rust work item,
return a cancellable completion or refuse before dispatch, and preserve
the invoking grant and attempt. A host can supply a bounded executor or
use an embedded reference implementation shared across sessions in one
process. Keep inline serial execution for small jobs. Test saturated
queues, competing queries, a paused consumer and cancel during shutdown
before selecting defaults. The current option configures object I/O
only. Hosts can build their service runtime through this factory at
startup. Attaching an already-running arbitrary runtime remains open.

| Host | Scheduling boundary for adoption |
|---|---|
| ProximaDB | Reuse the service reactor. Budget decode with other query operators. The current adapter's worker also waits for demand. Moving its entire receive loop to a shared CPU queue would pin a lane while idle. |
| Embedded Python | Share process-local Rust capacity for independent reads. Keep Python callbacks on their owning path and detach during native work as in [02d](02d-embedded-published-reader.md). |
| PostgreSQL | Each backend is a separate process. Integrate the existing scan helpers with server admission. Deduct Gather participants before granting helper CPU. Keep backend calls and interrupt probes on the backend thread. |

Compare inline pulls, admitted stream workers and bounded decode jobs
at matched CPU, memory, cache state and result digest. Count queue delay,
active and idle workers, first batch, throughput, tail latency, retained
bytes, cancellation drain, origin attempts and total cost. No performance
or scheduler adoption claim follows from a working reactor alone.

## F6 worker admission and progress (2026-12-21)

### Scheduling evidence and decision

Assume W synchronous workers. If W streams each deliver a batch and
wait for demand, a consumer that needs input W+1 before resuming them
can wait forever. Neither a larger queue nor stealing ready jobs frees
an occupied worker. Decide what can release its worker before choosing
a scheduler.

| Evidence | Consequence for this interface |
|---|---|
| [Task-graph scheduling](https://arxiv.org/abs/2011.03196) combines gang scheduling and work stealing for blocking dependencies in parallel linear algebra. | Reserve the full simultaneously live input width of a dependent stage together. Do not gang schedule unrelated queries. |
| [Morsel-driven parallelism](https://db.in.tum.de/~leis/papers/morsels.pdf) dispatches finite pipeline work with locality in mind. [Accordion](https://arxiv.org/abs/2502.18184) varies parallelism inside distributed queries. | Future tile jobs can share CPU dynamically at safe boundaries. Never revoke the last worker of a parked stream. Neither paper sets our tile size or degree. |
| [Rust runtime responsiveness](https://arxiv.org/abs/2610.09198) studies eventual progress of runtime components. [Tokio](https://docs.rs/tokio/latest/tokio/runtime/index.html) requires bounded tasks and poll times for fairness. [DataFusion](https://datafusion.apache.org/blog/2025/06/30/cancellation/) describes how long polls delay cancellation. | Keep long blocking pulls off async executors. Require cooperation on cancellation and measure drain time separately from submission. |
| [I/O-aware tasks](https://arxiv.org/abs/2111.01504) address storage congestion. [Oracle's multi-process storage study](https://arxiv.org/abs/2609.22781) finds different outcomes for async batches and synchronous reads. | Limit ranges and bytes separately from workers. Keep process-local execution and server admission for PostgreSQL. Local storage measurements cannot predict S3 throughput. |

These are design inputs. None establishes a throughput result for the
Reader. A controlled comparison must include queue time, failed starts,
first and last batch, p95 latency, CPU, retained bytes, cancellation
drain, attempts and cost, with the same inputs and verified digests.
Compare inline, admitted streams and finite work under independent and
dependent demand. Test blocked consumers, one CPU, cold and warm caches,
and mixed long and short queries before changing defaults.

### Host contract

```text
host synchronous threads -> serve -> idle workers
host plan -> try_reserve(live width) -> all reserved or none
    each reserved worker -> one owned job -> completion -> idle
    unused reservations -------------------------------> idle
close -> refuse new work, signal accepted jobs -> host joins
```

**2026-12-30 · Worker reservations.** Check that enough workers
are idle before allocating the list of slot indices. On success
scan the same prefix twice under the owner lock and request one
index per reserved worker. Test a gap in four slots, refusal at
four and at the largest possible width with three idle, and
recovery of all four slots after release. A width of zero still
fails before the closed check.

* The Rust host supplies dedicated threads to `ReaderWorkers::serve`.
  The Reader creates no threads. Registration is the capacity signal.
  Reject an entered Tokio context and PostgreSQL scan helpers. Never
  enlist a backend, Python callback thread or unrelated executor task.
  Use clean threads with compatible thread-local state. Keep PostgreSQL
  helpers under 06m and server admission. No change to Gather, Python,
  C, inline Rust or downstream defaults.
* Reserve a positive width atomically. Refuse insufficient capacity
  immediately. No waiting for an occupied worker or inline replay. A
  reservation owns actual workers until dispatch or release. A closed
  owner refuses even previously reserved submissions. The host prepares
  the whole stage before dispatch and cancels already submitted siblings
  if a later submission fails. Admission guarantees capacity, never
  simultaneous execution or atomic results. The host bounds captured
  bytes, completed results and concurrency across plans.
* Move a finite owned Rust closure onto each reserved worker. Create and
  drop the borrowed recorded stream there. Keep non-Send grants local.
  Preserve the existing open and proof checks, ReaderAdmission, range
  limits and retained leases. Select the object reactor independently
  via [the runtime option](#f6-recorded-object-runtime-2026-12-21).
  Thread-affine host callbacks remain outside this port.
* Give each job a fresh `ReadCancellation` and pass its clone to the
  actual read. Dropping a live completion requests cancellation. The
  host must wake its own blocking waits on cancellation. A cancellation
  observed before entry suppresses the body. One observed before result
  publication discards its output. A returned error from the read stays
  a read result. Dispatch failure, panic under unwinding and cancellation
  are distinct. Never automatically retry a job. Dispose of an unwind
  payload outside the lock. If its destructor panics, forget only that
  second payload to keep the serving thread usable. Process aborts and
  a second panic during active unwinding are outside this guarantee.
* Completion uses a one-shot channel. A job's captures are dropped before
  its result is available, also when it never ran. Wakers must return promptly. Availability follows
  worker cleanup. A result is no drain barrier. Close explicitly before
  joining. Close signals pending and running work, wakes idle workers and
  leaves final joining to the host. Noncooperative code can delay join.
  Reclaim unused reservations on drop. A retained Arrow slice remains
  charged until the last owner releases it.
* This is one synchronous job per reserved worker. A long-lived adapter
  waiting on demand pays for that worker throughout. Finite CPU tasks,
  per-tenant fairness, host rollout, process isolation, release artifacts
  and matched cost/performance qualification remain separate gates.

### Workflow, query and worker boundaries

```text
optional workflow     submit job -> reconcile receipt -> schedule follow-up
                              |                ^
query host             physical stages -> verify coverage and result
                              |
                       reserve live inputs
                              |
Reader                 scoped open -> bounded reads -> Arrow -> close
```

[CtrlStep's workflow](https://github.com/anvai-labs/ctrlstep/blob/a627368487bce4d3917b1e79c19a7333a3afe7f0/src/lib.rs)
validates task dependencies. Its
[store](https://github.com/anvai-labs/ctrlstep/blob/a627368487bce4d3917b1e79c19a7333a3afe7f0/src/bin/server/store.rs)
persists claims, leases and completions. A durable dependency edge waits
for a predecessor to finish. A streaming join may need both inputs live
before either finishes. Do not translate a queue slot, Arrow batch or
Parquet tile into a leased workflow task.

* For a scheduled rewrite, a workflow may submit a job and follow a
  durable receipt. On an ambiguous commit, reconcile the operation
  marker with the pinned table before allowing a retry. A lease alone
  cannot make a table commit idempotent. Never persist credentials,
  worker handles or raw batches in workflow state.
* For a join the host owns stages, dependencies, exchange, accepted
  attempts and complete disjoint coverage. Keep the host's native or
  DataFusion scheduler. Use the Reader for validated splits and physical
  I/O. File ownership remains stable even if the host changes CPU width.
* For an embedded scan keep inline execution available without a service.
  With a host executor use one shared admission owner per scheduling
  domain. Keep a stream completion alive through the final delivery.
  A consumer must accept a reply before waiting for the worker that
  sends it. A synchronous waker can otherwise create a wait cycle.

Keep the worker port alongside the Rust Reader through Group 5. Avoid
a dependency on a workflow server or a particular query engine. Extract
a separate platform-neutral crate only when independent consumers share
the same invariants and conformance tests. A pure graph validator could
then cover missing edges and cycles. Durable leases, streaming readiness
and physical coverage each retain their own state machines.

If multiple hosts adopt dependency validation, give that code its own
public Cargo package, version and contract tests. It can share a
repository with CtrlStep. Keep the package independent of the workflow
service, host runtimes, Arrow and private components. Hosts adapt their
own identifiers and limits. Keep the Reader usable without a graph.
Commercial integrations can add policy above the same public contracts.

## F6 finite work in a Rust host (2026-12-21)

A Rust host can run a finite stage on the public
[worker port](#f6-worker-admission-and-progress-2026-12-21) with
`published_reader::finite::run_finite`. It is the one adapter between
that port and [ctrlstep-graph 0.0.3](https://crates.io/crates/ctrlstep-graph/0.0.3).
Hosts share it instead of each writing the dispatch, cancel and coverage
rules again. No workflow service participates.

Amended 2026-12-22: the Reader now depends on `ctrlstep-graph`, pinned
with `=0.0.3`. The package has no dependencies, threads or unsafe code.
No public Reader signature names its types, so a host can pin another
version. Pinning the same one avoids two copies.

1. The host compiles completion dependencies with `Graph` and gives each
   attempt its own frontier. A stage works through a finite, approved
   sequence, such as independent chunks of values the host already owns
   after a checked read. A range confers no read authority. Keep recorded
   streams, grants, delete positions and retention charges under the
   existing Reader contracts. A parked stream still requires a worker for
   its entire lifetime and is not finite work.
2. The host reserves the group on its existing `ReaderWorkers` first. A
   shortfall is refused there, before any range is taken. The reservation
   sets the width and the host sets the grain. Workers take the next range
   when they are free. One that finds none returns to its owner at once.
3. The stage delivers one output per range, in input order, only after
   every job succeeded and the accepted ranges cover the input exactly
   once. Otherwise it delivers no output. The host bounds the bytes of the
   outputs, checks their content and only then advances its frontier.
4. On the first failure the stage cancels its token and its cursor, waits
   for the remaining jobs and returns that failure. An error, a panic,
   cancellation and incomplete coverage stay distinct. A sibling that
   stopped because of it never replaces the cause. Nothing is retried, and
   a new attempt needs a fresh token. The work must observe the token in
   its own waits. Once started, dropping the stage requests cancellation
   and cannot wait. A returned stage holds no job, and no job holds the
   closure or a grant in it. A worker drops the closure, since the caller
   may be async code. Only a stage that was refused or never started
   leaves that to the caller. Panics in destructors of outputs and errors
   are outside this guarantee. Close the owner before joining at host shutdown.

PostgreSQL does not use the adapter. Its parallel workers are separate
processes and share work through the cursor in shared memory. A scan
helper takes only files that the main backend thread has authorized
([06m](06m-scan-helpers.md)).

**2026-12-30 · Gathering chunks.** Take the first nonempty
worker's chunk vector and append later results into its spare
capacity before growing it. Check the buffer address across empty
completions and out-of-order ranges. This saves the first copy.
The vector can retain spare slots and final output conversion can
still allocate. Keep host byte bounds, failure handling and exact
coverage checks.

[Stage tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/published_reader/finite/tests.rs)
cover skew, empty input, errors, panics, cancellation, close, an abandoned
stage and inexact coverage. An
[external host](../../../src/backend/access/lakehouse/core/pgdatalake-core/tests/finite_stage.rs)
drives its own graph through the public API. CI runs both with and without
the Reader's default features. They use in-memory inputs.
[Tile tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_task_tests/embedded_cache/finite_tiles.rs)
run the adapter over the tiles of one pinned table with deletes, against a
loopback origin that records each request. They cover rows and requests
equal to a serial read, a failed tile, cancellation and limits that are too
small. A [recorded-open test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_task_tests/embedded_cache/recorded_sessions.rs)
covers the stream limit. They run with the default features only. Engine adoption and
performance qualification remain separate.
