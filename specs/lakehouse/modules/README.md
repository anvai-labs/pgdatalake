# Anvai Lake module specifications

See the [scan ledger](06o-portable-advice.md) for the 2026-12-27
scope. Only evidence and PostgreSQL shadow checks resume here.
Python and ProximaDB adapter changes remain deferred.

Start with the module you are implementing and [the shared contracts](00-integration-contracts.md). The product and rollout decisions remain in [Anvai Lake product](../17-anvai-lake-product.md) and [DML](../18-anvai-lake-dml.md). Module specs own implementation decisions and tests. The shared contract owns interface semantics.

| Work package | Read next | Primary source ownership | First independent delivery |
|---|---|---|---|
| Catalog and object storage | [01-catalog-storage](01-catalog-storage.md) | Rust catalog, storage, cache and session client | Verified load/commit against a fake catalog, scoped byte reads |
| Iceberg reads and batch transport | [02-iceberg-reader](02-iceberg-reader.md) | Manifests, scan planning, Parquet, Puffin, reader-side FFI and C batch conversion | Exact typed rows and physical ordinals on pinned mock data |
| Published scan cost and latency | [02e-read-window-policy](02e-read-window-policy.md) | Reader decision boundaries and offline evidence | Pinned per-action measurements, hard budgets and the cost–latency frontier |
| TPC-DS query planning and scan cost | [08c-tpcds-hotspots](08c-tpcds-hotspots.md) | PostgreSQL rewrite and path costing, shared reader geometry | Cross-engine EXPLAINs, matched-result controls and per-cohort SF1 ranks |
| Managed PostgreSQL visibility | [03-managed-visibility](03-managed-visibility.md) | TableAM read/transaction capture, local ledger schema and managed COUNT | Managed base + overlay evaluated against a fake pinned view |
| Capture-bound row security | [03c-managed-rls](03c-managed-rls.md) | PostgreSQL admission and executor policy checks | Serial invoker read and count against a matching heap |
| Staged publication | [04-staged-publisher](04-staged-publisher.md) | Publisher worker, durable claims and receipt transitions | [Lost-reply recovery](04a-publisher-recovery.md) with deterministic ledger and catalog checkpoints |
| Direct Iceberg mutations | [05-iceberg-mutations](05-iceberg-mutations.md) | Rust writer and snapshot assembly, direct COW orchestration | Delete-safe rewrite or explicit decline with an independent oracle |
| SQL and stock FDW package | [06-sql-and-packaging](06-sql-and-packaging.md) | FDW planner/executor, SQL diagnostics, extension install/build packaging | Stock PostgreSQL read package and fork ABI/install smoke |
| Heap CDC ingestion | [07-heap-cdc](07-heap-cdc.md) | Candidate connector and its checkpoint store | Replay-safe append log from deterministic transaction batches |
| Qualification | [08-qualification](08-qualification.md) | Fixtures, milestone smoke, CI orchestration and performance runner | Shared fixtures and a result/measurement receipt |

Cross-cutting module specs (owned by their work package, indexed here for
discoverability): [catalog definition and admission](01a-catalog-contract.md) (01/06),
[serverless filesystem and object-store attachment](01b-serverless-catalog-attach.md) (01/02/08),
[embedded workload experiments and choice of resolver](01c-embedded-workload-experiments.md) (01/02/06/08),
[run input, conformance smokes and implementation order](01d-run-input-foundation.md) (00/01/02/06/08/10),
[catalog sources and adapter qualification](09b-catalog-integration-profiles.md) (01/08/09),
[BI reuse](02a-bi-reuse.md) (02),
[physical file readers and planner dependencies](02f-file-reader-dispatch.md) (01/02/03/06/08),
[Parquet range delivery](02c-parquet-range-delivery.md) (02/08),
[embedded published reader and host adapters](02d-embedded-published-reader.md) (01/02/03/06/08),
[predicate evidence and optional indexes](02g-predicate-evidence.md) (02/03/06),
[execution choices and conformance cases](01k-execution-decision.md) (01/02/06/08),
[capture binding](03b-managed-capture-binding.md) (03),
[client receipts](03a-client-receipts.md) (03),
[scoped send admission](04b-scoped-send-admission.md) (04),
[publisher recovery](04a-publisher-recovery.md) (04),
[publication scheduler](04c-publication-scheduler.md) (04),
[FDW direct writes — opt-in append band](05b-fdw-direct-writes.md) (05/06),
[FDW bounded staging — implemented](05c-fdw-bounded-staging.md) (05/07),
[Anvai Lake I/O transition and switch gates](06e-lake-io-transition.md) (01/02/06/08),
[portable planning and embedded comparison](06f-portable-planning.md) (02/06/08),
[scan controls and disjoint tile ownership](06l-scan-controls.md) (01/02/06/08/21/23),
[Arrow transformations and host responsibilities](06g-arrow-transforms.md) (01/02/05/06/08),
[Lake I/O layering, Arrow contract and partition transforms](06h-lake-io-frame.md) (01/02/05/06/08),
[lake compute topology: writer, readers and fan-out](06i-lake-compute-topology.md) (03/04/06),
[elastic warehouse execution: cache scope, affinity and the process boundary](06j-elastic-warehouse-execution.md) (01/02/06/08),
[scan helpers: Rust decoder threads in one backend](06m-scan-helpers.md) (02/06/08/21),
[stock package on more than one PostgreSQL major](06n-pg-compat.md) (06),
[packaging review: one extension or two, and which majors](06p-packaging-review.md) (06),
[PostgreSQL batch aggregates](06q-postgres-batch-aggregates.md) (02/06),
[release contract](06a-release-contract.md) (06),
[scoped read handoff](06b-scoped-read-handoff.md) (06),
[governed published read](06c-governed-published-read.md) (06),
[core release gates](08a-core-release-gates.md) (08),
[I/O cost](08b-io-cost.md) (08),
[Join cardinality and the latency and request targets](08d-join-cardinality.md) (06/08),
[planner statistics sources](06d-planner-statistics-sources.md) (02/06/08),
[tiled Iceberg joins in native plans](08e-iceberg-join-tiles.md) (02/03/06/08),
[cloud profiles](09-cloud-profiles.md) (01),
[BI marketplace](09a-bi-marketplace.md) (02),
[downstream handoff](10-downstream-handoff.md) (00),
[instance ranges](21a-instance-ranges.md), [parsed metadata](21b-parquet-metadata.md),
[shared range proposal](21c-range-payloads.md) and
[acceptance matrix](21d-payload-tests.md) (02/06/08/21/23),
[retained object leases](retention.md) (03/01/04/08).

## Delivery order and dependencies

Start with [catalog selection and restartable embedded reads](01e-catalog-run-design.md) for the proposed order from discovery and single-host replay through authenticated releases, shared assignments and worker recovery.

For a new Reader distribution use the [transition dependency graph](06e-lake-io-transition.md#delivery-order).
Package qualification joins the object-generation and portability work.
Optional transport experiments and 01k execution work have independent exits.

### Reader performance and planner dependencies

The PostgreSQL extension owns SQL equivalence and plan selection. The shared
Rust reader owns authorized physical tasks, range scheduling, cancellation,
and batch ownership. The planner and reader each have their own enablement
and qualification gates.

| Work | Depends on | Evidence that unlocks the next step |
|---|---|---|
| Establish a comparable baseline | Module 08 and a fixed dataset. Record pins, foreign-table statistics, effective settings, full plans, actual loops, and origin counters. | Use equivalent query results and comparable plans to attribute differences. Record planner changes and reader settings in their own benchmark arms. [q35 attribution](../21-cache-performance-plan.md#q35-plan-attribution) |
| Qualify a PostgreSQL rewrite | The extension's deterministic matcher, an equivalence proof, and a matched control. | The q35 joined-input aggregate runs once. The fork and stock PG19 fixtures agree on rows and duplicate counts, including NULLs, empty groups, and unsupported shapes. [Spec 19 registry entry](../19-query-shape-taxonomy-and-cost-model.md#joined-input-extension-to-entry-1) |
| Fit and qualify plan selection | Existing CTE statistics, foreign cardinality and execution telemetry, the proven remedy registry, and the labeled sweep. | Fit and validate L1 against eligible variants and the ordinary plan. L2 requires the documented L1 residual threshold and its own latency and fallback evidence. The selector receives only candidates validated by the matcher. [Spec 19 interdependencies](../19-query-shape-taxonomy-and-cost-model.md#4c-slice-interdependencies-binding-order) |
| Qualify physical tile selection | The host proves join legality and supplies the authorized build. The [shared kernel](02d-embedded-published-reader.md#physical-tile-selection) estimates scan cost, seals the typed bound, prunes and batches surviving reads. | Prove coverage and result parity first, compare range unions at fixed coverage next, then measure decode and slots at fixed I/O. Stock FDW, fork FDW, managed cut and embedded consumers each exercise the same kernel. [Implementation gates](02c-parquet-range-delivery.md#implementation-gates-in-dependency-order) |
| Qualify bounded range overlap | An authorized task, decoder demand, existing cache identity, and an interruptible read. | Validate wire overlap, projected-byte coverage, cancellation and retained results. Promote the opt-in policy only after independent latency, byte and memory measurements. [Range delivery contract](02c-parquet-range-delivery.md#bounded-range-overlap) |
| Set PostgreSQL scan concurrency | FDW and managed base reads share an [instance-wide limit and session width](02d-embedded-published-reader.md#setting-scope-and-capacity-across-connections). | The [managed cut](03-managed-visibility.md#published-file-scheduling-after-cut-selection) selects the pin before scheduling files. |
| Integrate ProximaDB and Python | E3 owned published batches and [file tiles](02d-embedded-published-reader.md#file-tiles-for-host-scheduling) over one admitted exact pin. Each host supplies its planner, projections, residuals, scheduling and admission budgets. | ProximaDB qualifies split assignment, Arrow compatibility and blocking-worker bounds. Python qualifies Arrow C Stream/PyCapsule release, cancellation and retained buffers. Each host verifies visible row multiplicities at the same pin. [Host integration order](02d-embedded-published-reader.md#work-packages-and-integration-order) |

Reader measurements can inform plan selection through labeled telemetry.
The [training schema and measurement scopes](../19-query-shape-taxonomy-and-cost-model.md#reader-event-and-training-columns)
connect [shared physical tile selection](02d-embedded-published-reader.md#physical-tile-selection)
to the tenant's typed training columns, per-scan JSONB and columnar archive.
Record the effective range policy with each outcome so the model can
distinguish changes in scan work from changes in delivery time. ProximaDB
and Python can qualify the reader ahead of L1 or L2. Managed TableAM reads
also require the PostgreSQL visibility cut and overlay proof.

### Contracts for independent work

The [core-to-operator handoff](10-downstream-handoff.md) assigns a producer, consumer, failure owner and joint test to each cross-repository seam. Start parallel development with its stock-reader receipt and exact consumer decision cases.

| Independently owned slice | Freeze with these consumers | First integration gate |
|---|---|---|
| 01 cloud adapters, with a maintainer per AWS/Azure/GCP storage API | 02 supplies exact-pin read inputs, 05 supplies immutable object descriptors, 08 checks scope and request counts. [Cloud profiles](09-cloud-profiles.md) | Start with one Lakekeeper read profile. Qualify each real store and catalog/auth combination separately. |
| 03 capture and membership | 04 consumes bound segments and returns exact batch receipts. 06 maps a source handle to a bounded wait. [Receipt contract](03a-client-receipts.md) | Run ordinary SQL against 04 after recovery providers land. Test mixed-visibility duplicate rows, rollback and a fresh pooled connection. |
| 06 stock packaging | 01 and 02 provide scoped reads and pins. Downstream operators consume a signed digest, version ranges and capabilities. [Release manifest](06a-release-contract.md) | Clean stock install and upgrade with independent pinned results. Can ship before managed publication. |
| 08 conformance and fault fixtures | Every implementing owner runs the same versioned inputs. [Gate definitions](08a-core-release-gates.md) | Provider tests precede the live SQL/independent-engine smoke. Downstream deployment teams supply separate route, concurrency and failover receipts. |

Public contributors can complete every core slice using this repository. Hosted deployment, pricing, placement and cloud fleet orchestration use the downstream artifact contract. Teams can build against fixtures concurrently. Land one coordinated change when two modules share an extension upgrade, ABI export, fixture version or interpretation of a receipt.

Cut each delivery branch from the latest merged `origin/lakehouse-dev`. Modules are ownership boundaries. A branch can deliver one tested change across both sides of a boundary. The sequence below gives one team a serial path and identifies where another contributor can start against the same fixtures. [Branch rules](../RULES.md#1a-branch--promotion-discipline-amended-2026-11-20--the-binding-graph)

| Land in this order | Start with | Evidence that unlocks the next consumer |
|---|---|---|
| 1. Qualification harness and immediate guard | 08 provides an independent row oracle, exact pins, catalog request counters and deterministic barriers. 05 can independently land the COW guard on the existing write path. | Reproduce the lost-reply defect at remote acceptance and the pre-deleted-row rewrite on the parent. Unsupported rewrite inputs fail before a catalog commit, including after a replan. |
| 2. Catalog, local ledger and pinned reader | 01 implements pin resolution and single-attempt submission/lookup. 03 implements durable segment identity, claim membership and fenced local transitions. 02 consumes a fixed pin and resolves delete-filtered rows and physical ordinals. Each can start against the harness. | Provider tests cover a moved ref, a lost reply, two claimants, mixed PG visibility in one claim, and a file with a pre-existing delete. The ledger upgrade and catalog evidence carry the identities in contract v1. |
| 3. Publish and read staged appends | 04 integrates the 03 ledger, the 05 prepared append proposal and the 01 single-attempt adapter. 03 integrates the 02 reader and publication membership. The 05 append proposal can be developed during step 2, independently of its COW rewrite. | Kill the publisher after catalog acceptance and restart it. Assert one external append and exact managed rows before and after local completion. Exercise the SQL wait, cancellation, authorization and upgrade paths. Then qualify managed COUNT against ordinary scans. |
| 4. File corrections and performance | 05 enables direct COW only for verified 02 ordinals/delete applicability and 01 expected-base checks. 08 records a baseline after pinned result digests agree. | Concurrent delete or rewrite is either correctly applied or rejected. Historical and current rows match an independent reader. Compare before/after throughput, I/O and memory on the same verified dataset. |

The stock FDW build probe (06) can start in step 1. Its first read pilot requires 01 scoped access, 02 pinned reads and 06 role/upgrade tests. It can ship independently of staged publication. Heap CDC (07) can prototype capture and replay against a fake sink. A live CDC pilot depends on verified downstream receipts and checkpoint recovery. Additional catalog profiles each replay the same provider and end-to-end gates.

For every milestone run the prior smoke plus the new failure case. Record the exact revision, rows and snapshot IDs, raw samples, sample count, settings and a PASS/FAIL/NOT RUN per gate. Include commit-to-publication and fresh-consumer lag for writes, and first-row latency, fetched bytes and peak memory for reads. [Measurement and smoke protocol](../10-testing.md#milestone-tdd-and-smoke-receipts)

### Shared-file sequencing

| File or surface | Integration order |
|---|---|
| `table_reader.rs`, `session.rs` | Catalog/storage owns resolution (`table_reader.rs`) and CAS (`session.rs`) entry points. Reader and writer develop private task/encoding logic in their own files and wire into those entry points after the provider tests land. |
| `ffi.rs`, generated header, `cbindgen.toml` | Reader and writer develop private Rust signatures independently. Integrate handle/status definitions, exports and their C callers in one coherent slice per ABI change; CI requires a caller for each export ([01](../01-architecture.md), decision D2). |
| `tableam.c`, `lakehouse_tableam.h` | Visibility owns snapshot/capture and COUNT. Mutation work first adds the fail-closed guard or a scoped direct-write helper with a tested seam. Schedule any shared callback rewiring in a single integration change. |
| Extension SQL, Meson, workflow files | Ledger and SQL owners supply one upgrade/install sequence. Qualification owns the shared CI entry point. Module PRs can test privately without bumping a version in parallel. |

For each slice record the base SHA, module, interface version, paths touched, dependent providers, fixture IDs, red/green commands and any requested seam change. Review the provider and consumer together for a seam change. Keep optimizations and renames out of correctness slices unless they enable the required boundary.

Add a worked slice when two implementations could follow the brief and still return different rows, send a second commit, or make different promises to a caller. Stop once both owners can write the same failing scenario and agree on the observable result. [Staged append recovery](04a-publisher-recovery.md) illustrates this with a crash between a catalog commit and a PostgreSQL ledger update.

### Naming

Use **Anvai Lake** in product material and module headings, **AnvaiOps** for the company, and **pgdatalake** for the repo/project. Keep `lakehouse` for SQL extension, schema, GUCs, library and table AM, and `pg_datalake_*` for the C/Rust ABI. Name internal files for the responsibility they own. `lakehouse_sql.c` owns SQL entry points, `managed_count.c` owns managed counts, and `publisher.c` owns staged publication. Stable identifiers keep existing installations and downstream builds on the same upgrade path.
