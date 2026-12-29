# Anvai Lake I/O transition

**2026-12-28 · Reader Groups 3–5 resumed.** Follow the
[roadmap](../12-roadmap.md#frozen-tracks) and the
[Reader tracker](06e-lake-io-transition.md#reader-delivery-tracker).
The [scan ledger](06o-portable-advice.md) governs planning.
Python and ProximaDB adapter changes remain deferred.

**2026-12-21 · Proposed [Parquet fetch planning](02h-parquet-fetch-planning.md).**
Keep physical read selection and optional retention in Anvai Lake I/O.

**2026-12-14 · Decision for implementation.** Keep one public source in
pgdatalake during qualification. Deliver a pinned Reader first. Keep
PostgreSQL and embedded deployments independently usable. Changing the
source repository, enabling a cache profile and switching a deployed
reader are three separate decisions. No cutover date or new default is
implied by the [local experiments](fixtures/lake-io-switch/README.md).

## Component and format boundaries

**2026-12-14 · Target design.** Anvai Lake I/O owns two independently
selectable components, **Reader** and **Writer** (amended 2026-12-17: an
optional Frame sits above them, see [Superseded](#superseded)). They share file types,
schema mappings, bounded buffers and storage interfaces. Each component
can evolve without importing the other. Keep one implementation per
operation across hosts. These are logical boundaries within the current
tree. The names below do not allocate repositories or registry names.

```text
 PostgreSQL          Python / Airflow             ProximaDB
      +--------------------+--------------------------+
                     host admission
                            |
 +------------------- Anvai Lake I/O ---------------------+
 |  direct file set      table plan       catalog adapter |
 |  explicit manifest    Iceberg          REST / native   |
 |  or single object     Delta (planned)  or static input |
 |          |                 |                 |         |
 |          |                 +-- pin evidence -+         |
 |          +------ authorized tasks or output intent     |
 |                         /             \                |
 |     Reader -> Arrow batches       Writer -> receipts   |
 |       projection, deletes         layout, statistics   |
 |                   \                /                   |
 |            physical formats (Parquet first)            |
 |         scoped storage, generation, cancellation       |
 |             optional validated read ranges             |
 +--------------------------------------------------------+
        exact residuals            host commit and recovery
```

1. **Immutable Parquet.** Qualify a direct file profile next to existing
   Iceberg scans. Require an explicit object or a closed ordered manifest,
   scoped authority, schema mapping, length and authenticated generation
   per object. Fail on a missing or changed generation, including after
   eviction. A path, directory listing or observed length alone is
   insufficient. A local job must prove immutability for the read lifetime
   or stage a verified private copy. Use an independent file identity
   domain. Never synthesize an Iceberg UUID or snapshot to admit a file.
2. **Table protocols.** Preserve the existing Iceberg pin, sequence, schema
   and delete checks. A future Delta adapter reconstructs its versioned
   active files, column mapping and applicable deletion vectors before
   handing tasks to [02f](02f-file-reader-dispatch.md). Keep version
   identities protocol-specific. Unsupported protocol features, expired
   grants and unavailable snapshots must fail before delivery. Never
   recover from a table refusal by treating its files as a direct dataset.
3. **Write path.** A separately authorized [05d](05d-parquet-emission.md)
   operation creates new immutable objects and returns statistics, identity
   and generation receipts. A file-set publisher conditionally publishes
   the completed manifest. Table adapters prepare protocol-specific changes
   for the host's conditional commit. A failed or ambiguous commit cannot
   expose partial output through the previous pin. Keep ledger decisions,
   retries and reconciliation with the host under [07](../07-transactions.md).
4. **Qualification.** Record operation, file encoding and role, protocol
   and required features, catalog or direct authority, storage and host in
   [06a](06a-release-contract.md). Test the same Parquet bytes as an
   independently granted file and as part of a snapshot with deletes.
   The file view keeps all rows. The table view excludes deleted rows even
   with a hot cache. Repeat with replacement, old pins, cancellation,
   unsupported features and failed publication. Adding a codec never
   enables a protocol, catalog, write or repair implicitly.

The initial portable build isolates existing Reader code. A public
direct-file contract, portable Writer and Delta support each need separate
evidence. Preserve shipped Iceberg functionality throughout.

## Owners and contracts

```text
 pgdatalake (PGXS and fork)       Python / Airflow       ProximaDB
 planner, grants, MVCC, WAL       job and lifetime       permits, retries
            |                           |                    |
            +-------- admitted scan, budget and cancellation-+
                                        |
 catalog adapter or static publication  |        host runs exact residual
                 |                      v                    ^
                 +--> scoped pin -> physical Reader -> owned Arrow batches
                                        |
                       validated object lease and range plan
                              /                    \
                  current provider             optional range owner
                                             /                    \
                                   process handle            PG private IPC
```

| Boundary | Owns | Must remain independent |
|---|---|---|
| [00](00-integration-contracts.md), [01a](01a-catalog-contract.md), [01d](01d-run-input-foundation.md) | Enrollment, assignment evidence, field IDs, exact pin and refusal vocabulary | The host authenticates and grants. A provider description or a cache candidate cannot authorize data. A local job can open an admitted static publication without a service. |
| [02d](02d-embedded-published-reader.md), [02g](02g-predicate-evidence.md), [02c](02c-parquet-range-delivery.md) | Typed evidence, file and row-group coverage, projected ranges, delete positions, Arrow retention and cancellation | The host owns SQL equivalence, residuals, ordering, budgets and retries. Keep #328 conversion errors observable. Row-group scheduling must preserve absolute positions. |
| [23](../23-reader-reuse.md), [21a](21a-instance-ranges.md) | Optional immutable Parquet ranges under a live lease | No decoded result, grant, staged row, tombstone, delete plan or metadata in this tier. [23a](23a-published-inventory.md) separately budgets and validates unfiltered task inventories, then rebuilds per-open decisions. |
| [06](06-sql-and-packaging.md), [06b](06b-scoped-read-handoff.md), [06c](06c-governed-published-read.md) | PostgreSQL ABI, planner, FDW, TableAM, SQL migrations, DSM, owner lifecycle and managed visibility | Keep both PG packages in pgdatalake. No backend callbacks on Rust helper threads. Never translate a bound or governed scan to an ordinary direct scan. |
| [05d](05d-parquet-emission.md), [05b](05b-fdw-direct-writes.md), [07](../07-transactions.md) | Portable Writer candidate produces encoded files, statistics and receipts | Host owns mutation eligibility, snapshot preconditions, catalog commits, WAL, ledger and recovery. A Reader artifact confers no write capability. |

The open project supplies provider adapters, interfaces, reusable Maturin
bindings and conformance inputs. Keep ProximaDB's native operator, xCatalog
and orchestration in its own repository. The private Anvailake operator
owns tenancy, placement, rollout, billing and SLO evidence. Public CI must
succeed without a private checkout. [01k](01k-execution-decision.md) gates
execution sharing independently. No new scheduler or exchange is needed
for package qualification.

## Delivery order

```text
 existing assignment + v1 kit
       |                            |
       v                            v
 A  generation contract       B  in-tree package boundary
       |                            |
       +---------+------------------+
                 v
 C  host and profile qualification ---------> D  signed candidate and canary
                 |                                      |
                 +---- E  optional source move <--------+  rollback rehearsal

 A --> optional range experiments --> separate deployment decision
 05d + 05b + 07 --> independent Writer qualification
```

Use the existing [E1 to E3 handoff](02d-embedded-published-reader.md#work-packages-and-integration-order).
These letters describe dependencies for this transition only. They do not
renumber the [milestones](../12-roadmap.md).

**2026-12-17 · Layering and Frame.** [06h](06h-lake-io-frame.md#revised-delivery-order)
fixes the crate layers, the Arrow contract, the ScanUnit and the host
ports before the Reader crate is extracted. Its Groups 3 to 5 refine
step B, Groups 5 and 8 refine step C, Group 8 refines step D and Group 9
refines step E. The Reader ships first: the optional Frame has its own
later release line (Group 8F), and the Writer keeps its own track. It adds an
optional Frame for partition-local transforms that runs one ScanUnit on
the caller's thread. Hosts keep every scheduler and exchange. This keeps
the 01k deferral and the [statement](#owners-and-contracts) that package
qualification needs no new scheduler or exchange.

| Step and owner | First failure to exercise | Exit and what it unlocks |
|---|---|---|
| A · storage and qualification | Same-size replacement at the same path under a retained snapshot, then eviction or owner loss | Record the existing limitation. For each **new** shared profile require [generation evidence](#generation-evidence) on cold, warm, racing and reopened paths. Block unsupported exact reads. A narrow local rejection test alone cannot qualify a profile. |
| B · public packaging, in parallel with A | A supposedly portable build requires PG defaults, interruption hooks, a sibling checkout or a live catalog | Separate host callbacks and policy from the Reader behind existing in-process interfaces. Build the Reader alone without PG glue, SQL or Writer linkage. Preserve a compatibility facade and run the detached [kit](reader-conformance.md). Today's workspace ZIP still contains the combined crate. |
| C · host maintainers, after A and B | A host uses the right vectors with the wrong compiled Reader, or returns the right count with the wrong surviving generation | Check actual resolved source tree, lock graph and binary digest. Require the full [02d oracle](02d-embedded-published-reader.md#portable-oracle-and-handoff) independently in packaged Python and the ProximaDB adapter, plus stock and fork SQL gates. Verify each advertised [catalog and access profile](09b-catalog-integration-profiles.md). |
| D · release and operator, after C | Old host receives an unknown required capability, an unrelated image, or a new binary during an in-flight read | Verify [06a](06a-release-contract.md) provenance, predecessor compatibility, install and upgrade, rejection, drain, recovery and rollback on a disposable route. Only a separately approved deployment may progress to opted-in canary traffic. |
| E · public maintainers, after C and D rehearsal | Consumers still follow a branch, import PG internals or require duplicate fixes | Consider a dedicated `anvai-lake-io` origin only when independent release cadence justifies it. Check licensing and name availability, freeze one tree, verify identical fixtures, migrate ownership once, retain compatible pins and remove duplicate implementation. Requalify changed artifacts before switching hosts. |

### Generation evidence

A catalog snapshot identifies a publication. An origin validator learned
during the first range read identifies the bytes currently accessible.
After eviction the latter cannot prove which bytes the publisher selected.
The [current cold path](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges.rs)
relies on the immutable-source contract. A manifest-list digest alone
does not bind a data file's contents.

* For any new shared profile require live whole-object direct access and
  either enforced immutable keys for the entire pin lifetime or trusted
  evidence binding the publication to the exact object generation. Check
  a provider version or bound strong validator on the first payload and
  every miss. For a digest, prove the bytes before delivering them, using
  verified chunks or a fully verified object. A fresh HEAD, learned ETag,
  filename or length is insufficient. Apply the same test with reuse off.
* Keep generation evidence independent of cache residency. Fail the
  requested exact mode if identity cannot be established. A cache outage
  can bypass the owner only with the same live grant and pin. Denial,
  expiry, changed binding, failed validation or cancellation cannot fall
  back to another mapping, current head or cached payload.
* Partition by installation and effective authorization domain, including
  principal and grant generation for new profiles. Bind catalog route,
  storage authority, bucket, UUID, snapshot, schema and full object key.
  Use versioned fixed-width and length-framed components. Compare length
  and validator against the candidate before selecting complete half-open
  ranges. Keep current [21a identities](21a-instance-ranges.md) private.
  Embedded hosts must assign separate handles even when credentials match
  across principals. No credential-derived ID becomes a public wire key.
* Each independent handle validates before delivery, including followers.
  Recheck live authority and cancellation at publication and delivery.
  Preserve the existing grant and delete checks. Qualify object replacement
  before a cold open, between ranges and across owner restart, identity
  collisions, identical credentials under different grants, and a revoked
  grant while a batch waits. A late failure remains terminal.

**2026-12-14 · Stage A increment.** The [recorded Rust S3 path](../23-reader-reuse.md#recorded-s3-data-validators)
accepts host-supplied data validators. The [loopback controls](fixtures/lake-io-switch/data-validators.md)
cover retained, discarded and absent range owners. Before C, require an
authenticated evidence source, route and grant rotation, explicit bounds
for evidence, immutable metadata and deletes or equivalent proofs, and
concurrent fill and cancellation trials in each adopting host. Keep the
current SQL and package defaults until separately qualified.

**2026-12-14 · Stage A admission.** [Required evidence](../23-reader-reuse.md#required-evidence-and-admission-limits--2026-12-14)
separates enrollment policy from recovered data. Qualify the missing-map
case on a warm retry and enforce per-open file and string limits before
provider IO. Stage C still requires each host to bound evidence acquisition
and prove it restores both the policy and the authenticated map after
restart. Keep this outside v1 assignment bytes.

**2026-12-14 · Stage A recovery.** [Sidecar v1](../23-reader-reuse.md#recovering-recorded-s3-evidence--2026-12-14)
provides a common Rust codec. In Stage C, each adapter must demonstrate
durable winner selection, refusal on stale or absent references and
restart with its actual trust store. A local codec test cannot qualify a
host, change an installed package or authorize a release switch.

**2026-12-14 · Python Glue recovery.** The [02d host contract](02d-embedded-published-reader.md)
keeps required policy, the winning digest and the replaceable sidecar
independent. Exercise cold restart, losing publication, missing evidence,
route change and equal-length replacement with the installed wheel.
A private local winner store models a trusted host. Deployment still
requires independent proof of store authentication and rollback fencing.

**2026-12-14 · Local recovery gate.** Exercise the installed Python
[SQLite adapter](01e-catalog-run-design.md#local-glue-selection--2026-12-14)
with competing current selections, lost acknowledgement, independent
dispatch and substitution of a different valid winner. This qualifies
one local host only. Each deployment must still prove protected dispatch,
storage permissions, retry retention and failure recovery separately.

**2026-12-14 · Named inputs.** Exercise the [signed release verifier](01e-catalog-run-design.md#signed-release-v1--2026-12-14)
in the standalone Rust build and the installed Python wheel against the
same signed two-table vector. Retain per-host assignment recovery and
attempt lifetimes. Qualify any shared store separately before deployment.

### Resource ownership at the host boundary · 2026-12-14

The first admission contract in [02d](02d-embedded-published-reader.md#host-admission-for-recorded-reads--2026-12-14)
is additive to recorded Rust and installed Python local and Glue reads.
The embedding scheduler owns a process budget and creates a cancellation
token per attempt. A host can share capacity across bindings while keeping
separate grants and cache owners. Test saturation, cancellation and surviving
Arrow slices before switching a consumer pin.

PostgreSQL retains server-wide file-open admission across FDW and managed
backends. A process handle cannot replace that control. After a Reader pin
upgrade ProximaDB must attach the owner before dispatch to either directory
or remote storage. Keep engine task permits, spill limits and attempt
recovery in the engine. Require consumer evidence before claiming either
adapter enforces aggregate retained bytes.

**2026-12-14 · Completion at each host boundary.** The [installed Python
adapter](fixtures/lake-io-switch/python-wheel.md#recorded-comparison-coverage)
returns [recorded coverage](02d-embedded-published-reader.md#completed-recorded-scans)
on synchronous success. ProximaDB [#2677](https://github.com/anvai-labs/proximaDB/pull/2677)
pins the same Rust contract and waits for consumer EOF. Both keep capacity
ownership separate from the evidence. Neither completion proves that a
host committed a result. PostgreSQL retains its executor instrumentation.

**2026-12-15 · Stage C local candidate.** The [three-host record](fixtures/lake-io-switch/common-source.md)
matches the same immutable source across stock PG19, installed Python
and an isolated ProximaDB adapter build. That adapter revision rejects
empty projections. The [installed row checks](fixtures/lake-io-switch/python-wheel.md#installed-row-checks)
extend Python coverage on the same binaries. A dedicated count source must
hold its reservation through the fold and return a result only after
successful close. A projected source still needs a nonempty schema. Keep the current consumer pins until each host
passes the required [02d oracle](02d-embedded-published-reader.md#portable-oracle-and-handoff)
and the remaining switch gates.

### In-tree dependency check

**2026-12-14 · Stage B build contract.** Build one package in two
separate Cargo invocations. Keep `host-integration` enabled by default
for compatibility. The Reader build uses `-p pgdatalake-core
--no-default-features`. The [package checks](reader-conformance.md#reader-dependency-check--2026-12-14)
use the same immutable source and lockfile. No generated or substituted
library root is eligible. Cargo features are additive. A parent selecting
the default feature can restore the combined surface, so build and check
the actual host graph separately before relying on the smaller profile.

| Capability | Reader | Default integration |
|---|---|---|
| Data access | In-process cache owners, scoped handles, trusted S3 validators, native cancellation | Same plus PostgreSQL statement scopes, worker imports and private IPC |
| Authority | Host grant, bound object hierarchy and per-open validation | Same checks plus adapter-specific admission |
| Interruption | Native cancellation token | Native token or backend interruption probe on the calling thread |
| Grant and resolution callbacks | Keep host authorization and the enrolled metadata resolver for [recorded S3 reads](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/published_reader/s3_run.rs) | Same recorded access contract |
| Mutation | Omit table creation, commits, staged publication and object writes | Existing host mutation paths |
| Verification | Strict lint, external assignment tests, compile-fail API checks and native Arrow smoke | Workspace checks, SQL and stock package gates |

**2026-12-14 · Python package boundary.** The Linux wheel selects the
Reader profile directly. The PostgreSQL default remains combined. Check
the [resolved wheel graph and installed module](reader-conformance.md#python-wheel-boundary--2026-12-14)
in the same build that runs the embedded fixture. Keep authorization,
credential lookup and callback delivery in the Python host. This gate
covers the compiled dependency boundary. Stage C still needs independent
host evidence, cancellation and recovery trials before a route switch.

Retain the preceding dependency directions. No PostgreSQL fallback,
listener, external service, new cache namespace or write grant is needed
for the Reader build. The Cargo feature selects code. It provides no
runtime privilege enforcement. Local spill and cache writes remain
permitted. Keep host pins and deployment unchanged until C and D.

| Shared definition or operation | Dependency direction |
|---|---|
| Physical type mapping | Parquet compatibility and missing columns use the same optional primitive mapping as emission. The writer owns unsupported-type errors. |
| Direct S3 settings | Storage owns the option type. The catalog session re-exports the original name and owns the policy for merging catalog configuration. |
| Snapshot rewrite keys | Catalog publication owns summary names read by scans and written by maintenance. |
| Initial metadata capacity | The metadata store defines the initial value. The FFI re-exports the existing name for the C setting. |
| Deletion vector | Managed maintenance decides eligibility, disjointness and replacement. The scoped plan opens only an admitted Puffin task by ordinal and keeps credentials and storage handles private. |

[Reader profile evidence](fixtures/lake-io-switch/reader-profile.md)
includes a native attachment built with host integration disabled.
Host adoption still requires evidence for each built artifact,
including grants, cancellation, retained batches and snapshot identity.

**2026-12-16 · Stage B extraction.** [06f](06f-portable-planning.md)
isolates file grouping inside the existing build. The combined host and
Reader-only package profiles and their separate checks remain mandatory.

### Reader delivery tracker

**2026-12-28 · Design recorded.** Use this checklist for new profiles.
It refines [the stages](#delivery-order) and [06h groups][groups06e].
The [roadmap][hold06e] controls starts. Check off a deliverable only
with the tested revision, consumer pin where applicable, artifact
identity and linked evidence. Record a refusal or a missing prerequisite
as open. Existing fixtures keep their original scope.

```text
A  identity and storage proofs ------------------+
B  contracts -> ports -> isolated Reader --------+--> C hosts --> D
                               |                                 ^
Group 2 baselines -------------+--> Group 7 comparison ----------+
PostgreSQL 06q profiles and eligibility run independently
```

- [ ] **A · Storage maintainers.** After a named restart, test OS
  files and direct object APIs independently against the same
  [backend contract][io06e]. Include the mount and provider failure
  cases for the chosen routes. Require generation proof after owner
  loss for new shared reuse.
- [ ] **B · Reader maintainers, alongside A.** The owner resumed
  Reader work on 2026-12-28. Track [vector coverage][v06e] and
  keep the remaining host checks open. Complete Groups 3,
  4 and 5 in order after the Group 1 decisions. Keep platform calls
  out of the contracts. Test unsupported combinations, revoked
  assignments, exhausted admission and cancellation. Prove the
  locked Reader build independent of PostgreSQL. Capture Group 2
  baselines before refactoring. Compare after Group 5 in Group 7.
- [ ] **C · Binding maintainers, after A and B.** Use the
  [02d stream gates][s2] and [platform tests](#platform-qualification).
  Qualify each authorized host independently on its pinned graph.
  Keep the Linux callback tests. Exercise F1 pull delivery on the
  candidate with an empty scan, early close, retained slices,
  zero-column rows and a failure after delivery. Require separate
  Python and ProximaDB restarts and pins.
- [ ] **D · Release and deployment owners.** Complete Group 8 after
  Group 7 with F1 interoperability and the required consumer receipts.
  Verify the signed candidate, canary and rollback under 06a before
  switching. Leave the optional source move at E and Group 9.

The optional Frame follows Group 5 with its own release gates.
Writer work and PostgreSQL [06q](06q-postgres-batch-aggregates.md)
retain their own dependencies. No platform test substitutes for a
native SQL reference or authorizes a serving plan change.

[v06e]: 06h-lake-io-frame.md#reader-vectors
[groups06e]: 06h-lake-io-frame.md#revised-delivery-order
[hold06e]: ../12-roadmap.md#frozen-tracks
[s2]: 02d-embedded-published-reader.md#work-packages-and-integration-order

### Platform qualification

**2026-12-28 · Design only.** Apply the [Reader boundary][attach06e]
within the existing build and host gates. The Python wheel currently
targets Linux and includes both directory and Glue/S3 reads. Keep
that coverage. Qualify each filesystem or object storage deployment
under the [backend contract][io06e]. A first macOS candidate would
expose Glue/S3 alone. The work requires a separate restart and a
pinned consumer.

1. Start with a failing import and scan test for the intended target.
   Build the Reader without PostgreSQL integration. Check the locked
   graph, native exports and installed wheel. Import must succeed
   without the directory backend. An unsupported local scan must
   report unsupported with zero grant, resolver, I/O and batch calls.
2. Compare Rust and Python on both v2 pins with the same field IDs
   and route. Run all four [02d row cases][rows06e] on each offered
   route. Check schema, NULLs, deletes, visible values, multiplicity,
   retained slices and release. Exercise revocation, cancellation,
   a failed second batch and an explicit fresh attempt. Keep the
   Linux two-route gate. A single route cannot satisfy that gate
   or establish full host parity.
3. Record the platform, build, Arrow versions and consumer digest
   with the profile receipt. Require independent route checks for
   each deployment. Neither an emulator pass nor a successful build
   qualifies a new deployment or a different catalog or signer.

[io06e]: 01b-serverless-catalog-attach.md#read-backend-contract
[rows06e]: 02d-embedded-published-reader.md#portable-oracle-and-handoff
[attach06e]: 06h-lake-io-frame.md#reader-attachments-and-arrow-delivery

### Deployment experiments

Keep PG's private Linux owner and direct Rust handles for embedded clients.
Share only eligible published ranges between FDW and managed reads.
Preserve [scoped exclusions](../23-reader-reuse.md#scoped-range-admission).
Use the OS page cache for local files. A resolver can change without
requiring a catalog proxy. No host connects to another host's private IPC.

1. Measure duplicate **missing** intervals after independent generation
   checks. Start with identical holes. Return pending immediately from the
   serial owner. Bound queue length, bytes and wait time. Allow a timed-out
   follower to read conditionally. Fence late fills, stale discards, spills
   and promotions by owner epoch, generation and reservation. Cold first
   payloads can still duplicate before a validator is established.
2. Compare today's one-shot Unix channel with fair bounded persistent
   channels and individually authorized immutable extent leases. Keep
   eviction and index writes with the owner. Do not export a descriptor
   spanning other domains. Charge retired bytes through the last reader.
   Test slow holders, worker death, descriptor pressure and reuse during
   eviction. Bind replies to request, owner, version, interval, generation,
   tier and payload integrity. Retire ambiguous channels on timeout.
3. Measure short-read tails, per-client wait, exact results, CPU, validation,
   provider and service bytes, peak memory including active buffers, and
   cancellation at equal admission. Compare the [thread arms](06m-scan-helpers.md#factor-the-comparison)
   separately. Do not multiply Gather workers by decode threads.
4. Require measured overlap across independent processes before proposing
   a node daemon. Authenticate peers, assign domains, verify fills, enforce
   quotas and negotiate protocol versions. TCP loopback is optional.
   Require separate multi-host cost and failure trials before remote use.
   None of these experiments gates a release using unchanged local modes.

## Switch checklist

* Keep the Rust crate and Python imports compatible. Check registry history
  before assigning an unused 0.1.x package version. The [recovery prerelease](../retro/v0.1.0-reader.1.md)
  and crate metadata do not attest a distribution. Version the API,
  run-input wire, fixture digest, IPC, Arrow ABI and SQL migrations
  independently. Reject unknown required semantics before admission.
* Match a common source and kit digest across builds. Record the host
  revision, toolchain, lock, features, platform, Arrow version, binary
  digest, provenance, SBOM and tested capabilities. Check both pins,
  residuals, deletes, empty and zero-column results, retention after close,
  blocked cancellation, sticky failure and grant rotation. A host that
  declines a mandatory case remains unqualified.
* Pin immutable artifacts in each consumer. Retain the downstream public
  contract lock and add nested I/O and image provenance. Reject mixed
  generations. Run predecessor and candidate matrices, including managed
  recovery and dump/restore where applicable. Keep old attempts on their
  pinned generation until drained. Route back first on failure. Downgrade
  binaries only when persisted intents, payloads and receipts remain
  readable. Otherwise fence, reconcile and roll forward or restore.
* A named release still requires the [release ceremony](../RULES.md).
  Missing evidence holds the relevant switch. Keep the previous working
  route and do not promote a profile from an emulator result alone.

## Superseded

2026-12-28. Narrow the December 22 freeze to let Reader B
verify common contracts before extraction. The original hold required
the owner to name a restart. Other stages keep their start conditions.

2026-12-14 · The temporary probe required replacing the crate root and cleaning artifacts with the same package identity. A separate Cargo feature selection gives the compiler a distinct build graph and permits direct linting.

**2026-12-14 · Stage B increment.** [Compile the reader graph](reader-conformance.md#reader-dependency-check--2026-12-14)
from the second extraction of the same workspace candidate. Keep the
combined library and public paths compatible. The probe uses the same
source files with a smaller crate root to detect imports from omitted
modules. It covers one prerequisite for B. It cannot select a production
artifact, certify read-only access or qualify a host.

**2026-12-17 · Two components only.** "Component and format boundaries"
named Reader and Writer as the only Anvai Lake I/O components.
[06h](06h-lake-io-frame.md) adds an optional Frame component above them,
for partition-local transforms, with its own release line. Reader and
Writer stay independently selectable. Reason: partition-local transforms
belong in one shared layer rather than in each host, and a Frame inside
the Reader would make every Reader consumer take it.

## Catalog reuse controls (2026-12-20)

[23a](23a-published-inventory.md#shared-controls-and-ownership-2026-12-20)
owns the portable inventory policy. Host controllers translate their
settings once at owner creation. [23](../23-reader-reuse.md) owns the
backend REST configuration lifetime. Keep grants and live pointers
outside both retention decisions.

### Control ownership across hosts

[06l](06l-scan-controls.md) applies this order to disjoint work, shared
byte coverage and controller compatibility. It distinguishes an advisory
preference from a resource limit that must survive every delegation.

Put every portable I/O behavior behind a typed control in Anvai Lake I/O.
Only the controller knows whether a value came from SQL, a deployment
profile, command line, environment or a Python argument. A host can offer an
opinionated profile by specifying just the fields it wants to change.

```
I/O defaults -> caller profile -> system/server settings -> session -> call
                                                            |
               mandatory resource limits and grants --------+--> I/O owner
```

An omitted field inherits. Explicit false and zero remain meaningful.
Preferences resolve from left to right, then I/O applies hard limits.
A server preference can be overridden. An administrator ceiling cannot.
PostgreSQL handles variable scope, permissions and rollback. Schedulers
supply resource grants. Neither implements a second eviction or admission
algorithm. Resolve before sharing an owner. Share the same owner for
concurrent requests in the same domain under the same policy, charge its
capacity once and retire it when a policy changes. A caller with a tighter
budget cannot silently borrow a larger owner's entries.

| Existing family | Portable responsibility | Controller responsibility |
|---|---|---|
| Catalog, metadata and inventory | Lifetime, evidence, eligibility, invalidation and capacity | Supply the current grant, table identity and optional owner |
| Range cache, transport and validation | Keys, tier policy, coalescing, prefix size and validator checks | Provision directories, process or instance service and isolation domain |
| File opening, prefetch, windows and decode | Enforce reader limits, choose defaults, account for batches | Grant CPU and memory, translate cancellation and backpressure |
| Predicates and pruning | Interpret portable evidence and retain unknowns | Prove expression semantics and evaluate residual SQL |
| Write layout and retries | Resolve table properties and emission limits, check replay eligibility | Supply transaction scope, durable identity and host preferences |
| Metering | Report requests, retained bytes and work | Select reporting and account for deployment cost |

Migrate one family at a time with omitted, explicit override, bypass and
hard-limit controls in the consuming host. Keep existing public names.
Do not add a second parser for host variables in I/O. SQL join planning,
PostgreSQL worker lifecycle and publisher scheduling remain host concerns.
Catalog retention and the [seven physical read preferences](02e-read-window-policy.md#physical-read-preferences-2026-12-21)
now follow this model. Hosts expose different subsets of the settings.
The other rows guide subsequent migrations.

### Measuring retained Parquet validation

The host owns grant, role and snapshot admission. Anvai Lake I/O owns the
fixed-window observation over actual provider probes and the bounded
per-study state. PostgreSQL exposes the two windows through a diagnostic
setting; an embedded host can attach the same observer to its reader cache.
The qualification and future access-lease gates are recorded in
[reader reuse](../23-reader-reuse.md#measuring-validation-age-on-retained-parquet-data).

## Writer extraction status · 2026-12-21

The first [05d](05d-parquet-emission.md) file encoder lives in the
in-tree Rust workspace as `anvai-io-writer`. Keep its manifest in both
source distributions that reconstruct the workspace. The PostgreSQL
host feature selects the dependency. A Reader-only build excludes it.
The Writer has no Reader, SQL host, object store or catalog dependency.
It is unpublished. No Reader version, consumer pin or authority changes.

## Composition at the file boundary · 2026-12-21

Use **protocol adapters over shared file codecs**. Decide authority and
visibility once, before dispatch. Select a codec by physical encoding
and a consumer by role. Neither a filename suffix nor field IDs tell us
that an object is a table, a live member or safe to expose.

```text
  authorized input        protocol adapter             file role
  single file + pin  -->  direct, physical schema  -->  data
  Iceberg snapshot   -->  manifests + sequences    -->  data / deletes
  Delta version *    -->  checkpoint + log replay  -->  data / checkpoint
                                      |                 (* future only)
                            role-specific evidence
                                      |
                           shared Parquet I/O
                           /                \
              decoded Arrow batches      provisional files
                        |                       |
             apply visibility rules      prepare publication
                        |                       |
               host residuals           host conditional commit
```

* **Direct.** A whole-file grant covers every physical row, including
  rows a table might hide. An independent pin binds length and content.
  Project physical names. Publishing one file or an ordered file set
  requires separate destination authority.
* **Iceberg.** The table planner resolves the snapshot, tasks, field IDs,
  schema evolution, sequence rules and applicable deletes. The Writer
  requires a bound schema. The host commits manifests and metadata under
  the table preconditions. Keep the [05d](05d-parquet-emission.md)
  encoder independent of the catalog.
* **Delta (design only).** Bind the table identity, version, reader and
  writer features. Reconstruct active files from a valid checkpoint and
  ordered subsequent log actions, or the full necessary history. Respect
  removes, partitions, column mapping and deletion vectors. A checkpoint
  encoded as Parquet feeds log replay only. A data file uses the same
  physical decoder with Delta's own mapping and visibility rules. Prepare
  log actions and perform conflict detection in the Delta adapter. Require
  separate read and write qualification. Refuse missing history or
  unsupported features without a directory-scan fallback.

### Why this boundary

1. Use one file in two contexts. A direct grant must see a deleted row
   that an Iceberg snapshot excludes. Share validated physical bytes
   only under compatible grants. Never reuse a decoded table result by
   path or content hash alone.
2. Rename a column without rewriting its file. A physical projection,
   Iceberg field ID and Delta physical mapping can yield different logical
   names. A single inherited table reader would embed one protocol's
   assumptions in the others. Bind the mapping in the adapter.
3. Fail after closing the last file. Encoding proves neither publication
   nor ownership. The direct publisher, Iceberg catalog and Delta log
   have different commit and recovery evidence. Keep them outside the
   file sink and never retry an ambiguous commit as a direct write.

Prefer a small explicit entry point per admitted operation to a generic
format switch in each wrapper. Avoid a second Parquet implementation or
a speculative universal table trait. Extract further common interfaces
when a second qualified protocol demonstrates the same invariant.
[02f](02f-file-reader-dispatch.md) owns read admission and
[06k](06k-arrow-table-writes.md) owns table actions.

### Qualification order and failure cases

The embedded [file consumer](../../../src/test/lakehouse/fixtures/direct_parquet_consumer.rs)
shows the initial boundary. A host can link the Reader without PostgreSQL
and add the Writer independently. The [PyArrow fixture](../../../src/test/lakehouse/fixtures/direct-parquet-check.py)
checks schema, projection, data, grouping and compression on tagged and
untagged files. The first Reader takes an owned byte vector. The Writer
takes a stream of batches. This qualifies neither a remote dataset API
nor publication.

| Next gate | Evidence required before enabling it |
|---|---|
| Immutable file set | A closed ordered inventory with independent object grants. Reject a replaced object after eviction. Hold a reader on the prior inventory across publication. |
| Shared remote reads | Admit a pinned range source through existing reader budgets. Prove the same visible rows with cache on and off, including table deletes. A direct grant must never be inferred from a warm cache hit. |
| Table write | Qualify [06k](06k-arrow-table-writes.md) against Iceberg first. Fail after file upload and before commit. Prove that the previous pin stays readable and retries cannot duplicate an effect. |
| Second protocol | Use independently generated Delta histories. Compare full and checkpoint-based replay at the same version, including column renames, replaced files and deletion vectors. Refuse incomplete checkpoints, missing required sidecars, log gaps and unknown required features. Verify that no checkpoint rows appear as data. |

Protocol references are the [Iceberg specification](https://iceberg.apache.org/spec/)
and the Delta transaction log's [checkpoints](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#checkpoints),
[column mapping](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#column-mapping)
and [deletion vectors](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#deletion-vectors).

### Standalone Parquet datasets and logical export · 2026-12-21

The embedded Rust contract adds an ordered, immutable inventory to the
single-file operations. It covers one generation of a flat dataset. The
host binds the expected physical Arrow schema, inventory and destination
to the same trusted generation. Keep storage authority out of the plan.

```text
Iceberg snapshot -> map fields, apply deletes and policy -> visible Arrow
                                                               |
direct batches --------------------------------------------> Writer
                                                               |
                                              provisional objects + pins
                                                               |
                                host validates, publishes manifest last
                                                               |
                 pin one manifest -> authorize each object -> Reader
```

* A conversion is a logical scan, even when planning reports no delete
  files. Feed the final projected batches to [05d](05d-parquet-emission.md).
  Never enumerate a table directory or relabel a table task as a direct
  grant. Unsupported deletes, an expired grant or a late source failure
  aborts the export. A future Delta source must first prove its own
  visibility under the same rule.
* Bound membership and each resident file before transfer. An empty set
  has a schema and zero rows. Bind each nonempty part by unique host
  object identity, length, SHA-256 and positive row count. Equal content
  under distinct identities may represent repeated rows. The host must
  canonicalize identities, cap manifest parsing and check object scope.
* [02f](02f-file-reader-dispatch.md) opens members in manifest order.
  A replacement after eviction fails on the next open. A newly published
  generation cannot redirect an existing stream. A late error invalidates
  the result even if the consumer has already seen a prefix.
* The first slice returns an in-memory inventory. Storage adapters own
  create-only object writes, durable acknowledgments, conditional manifest
  publication, ambiguous-outcome recovery and collection of abandoned
  objects. Qualify those operations separately before exposing remote SQL
  or Python CTAS. Whole-file input remains a host admission decision.
  No change to the Iceberg table commit path or the reader-only profile.

### Immutable Parquet publication v1 · 2026-12-21

An embedded host may publish one dataset generation at a fresh,
authorized object prefix. The storage handle, grant, prefix, random UUID
and eventual manifest pin form one attachment. Never obtain credentials,
endpoints, paths or permission from the manifest. Require atomic
create-if-absent and immutable retention of all members. Replacing a
mutable "latest" pointer, collecting orphans, coordinating several
tables and powering SQL CTAS are separate host decisions.

```text
visible Arrow -> seal spool -> create part -> repeat to clean EOF
                                                |
                          stage manifest and give its pin to the host
                                                |
                         host journals intent before conditional create
                                                |
                          acknowledged or exact replay -> publish pin
                          different bytes              -> conflict
                          insufficient evidence        -> unknown
```

* The manifest is the sole membership record. The host reserves a unique
  generation before staging. Under the prefix and UUID, derive each
  part name from its ordinal. Write `manifest.json` last. A failed stream
  can strand unreferenced objects. Never list them to reconstruct a set.
  Keep the old generation readable even if the new attempt fails.
* Return the exact manifest pin before commit so the host can reconcile
  after restart. On a lost reply or conflict, compare the stored manifest
  with the prepared bytes. Only identical bytes prove success. Preserve
  an ambiguous outcome when the read cannot establish identity. Never
  overwrite, retry as a new publication or infer absence from a timeout.
* Authenticate length and SHA-256 against the external pin before decoding
  a manifest. Limit v1 to 4 MiB of JSON. Bind version, prefix, generation,
  physical columns, schema annotations, per-part lengths, digests and rows.
  Restrict the first physical profile to published Arrow Boolean, Int32,
  Int64, Date32, Utf8 and Decimal128. Accept bare fields or complete
  positive canonical field IDs. Refuse unsupported metadata and types
  before storing data. Only host-approved public schema metadata belongs
  in the manifest. The host retains snapshot provenance separately.
* A read-only build can verify the manifest and stream its ordered
  inventory through [02f](02f-file-reader-dispatch.md). It gains no
  write authority. The caller must authorize each load under the same
  storage scope. Reject a changed object even if its length is unchanged.
  Keep [05d](05d-parquet-emission.md) rollover, spool quotas and codecs.
  No per-row upload, second object-store client or file-sized upload buffer.
