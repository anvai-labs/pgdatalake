# Published input selection for catalogs and embedded hosts

**Proposed v1 contract.** A PostgreSQL statement can select the current source table. A Python job can open a publisher-approved file. A ProximaDB worker can resume a split selected by either route. The run record identifies the publication and columns the caller selected. At execution, the host and provider establish whether the effective principal may read them now. [Catalog interfaces](01a-catalog-contract.md) · [Embedded workloads](01c-embedded-workload-experiments.md) · [Host execution](02d-embedded-published-reader.md)

## Boundaries and ordering

```text
 discovery -- observed definition --> host UI / SQL attachment
                                          |
 host owns immutable request + enrollment + effective identity
                                          |
    exact pin / static file     named release       current source
                 |                   |                    |
           catalog or file     publisher revision    enrolled catalog
                 +-------------------+--------------------+
                                     |
                   capture verified per-input identities
                                     |
            statement lifetime OR create-once durable run store
                                     |
                        fresh grant for this attempt
                          /                       \
                scoped direct observation     protected provider plan
                       |                               |
                  02d owned batches               06c scoped output
                          \                       /
                          host residuals and sink
```

| Seam and owner | Inputs → output | Grounding rule and failure behavior |
|---|---|---|
| Discover/describe, module 01 | Authorized inventory scope and segmented name → sourced, possibly partial table definition | Discovery can ship by itself for Purview, Knowledge Catalog, HMS and provider-native tables. A discovery object is structurally invalid as a run record. Exact execution can work under a grant that permits no listing. |
| Choose, host + module 01 | Authenticated request and enrolled profile → one verified resolution per input | `exact` selects the requested pin. A static exact request also binds the digest of the exact stored metadata bytes. `release` resolves the name to **one** publisher revision and checks every requested member against that revision. `current` contacts each table's enrolled catalog. A new current-source request fails on outage even when an old export is readable. |
| Persist/recover, host | Trusted (installation, run ID), original request bytes, candidate identities → committed winner | A statement can own the winner in memory. A restartable job installs it atomically before dispatch and recovers it by the same key. Concurrent first attempts may each resolve. Only the committed record may drive workers. An ambiguous acknowledgement requires reading the original key. Changed intent or corrupt state stops dispatch. |
| Authorize/reopen, host + 01/06 | Winner, per-attempt effective principal and binding → scoped observation or governed plan | Obtain the current grant before contacting the chosen route and check it again before handing over a plan. Production also enforces expiry, roots, cancellation and revocation during reads, cache delivery and batch delivery. A replacement UUID, generation, authority or profile invalidates the binding. Protected inputs use a fresh 06c plan with source-pin and viewer proof. A refusal cannot dispatch raw I/O. |
| Plan/consume, module 02 + host | Admitted pin, ordered transport field IDs and budgets → lazy batches, explicit EOF or error | The table-format reader owns snapshot/schema binding, deletes and physical rows. PostgreSQL owns roles, SQL residuals and its managed cut. Python owns Arrow release and cancellation. ProximaDB owns disjoint splits, backpressure and index publication. The orchestrator or sink owns retry after partial output. |

## Wire and replay rules

The [JSON Schema](fixtures/run-input-v1.schema.json) describes a committed record at its root and the original request at `#/$defs/request`. Use the [exact-file request](fixtures/run-request-v1.json) and its [matching record](fixtures/run-input-v1.json) as shared examples. The v1 selector applies to a group of named inputs. A workflow that needs different selectors can capture separate groups before dispatch. A common business cut across groups needs an independent publisher or source guarantee.

* **Request identity.** The host freezes the original UTF-8 JSON request bytes. Hash those exact bytes with SHA-256. Retain the bytes for retries, including their original serialization. Compare selector, all aliases, authority, profile, binding ID/generation, UUID, ref, acquisition route and ordered field IDs with the independently supplied intent. Compare exact pins, static metadata digests and explicitly requested release revisions as applicable. The digest detects different intent under a reused run ID. It authenticates neither a caller nor a resolver. Installation and run ID come from the trusted execution context.
* **Publication identity.** JSON carries a canonical signed 64-bit decimal string or explicit null for an authority-proved empty publication. Missing, expired, denied and failed lookups return separate failures. Only the selected Iceberg schema supplies the schema ID and field IDs. Preserve projection order, including zero-column requests. A host must qualify duplicate-field transport or decline it explicitly. JSON numeric schema/field IDs and binding generations use integers. Reject duplicate object keys, unsupported versions, unknown fields and invalid bounds at intake. Wire values carry opaque nonsecret identities. Credentials, signed URLs, mutable endpoints and live execution handles stay in the enrollment.
* **Metadata identity.** `sha256` identifies the complete stored metadata bytes and is mandatory for the static profile. A direct catalog profile can instead qualify `manifest_list_sha256` for a nonempty selected snapshot, under the verified UUID, pin and schema. A new catalog head can then reopen the retained old snapshot through a newer metadata envelope. A digest match alone proves neither ref eligibility nor storage authority. A `provider_revision` needs independently verified, immutable, source-pin-scoped semantics, including for a governed source or an empty publication. Index revision, mutable table ETag, temporary output ID and provider table version alone cannot supply that evidence. Refuse an unsupported witness before delivery.
* **Release membership.** The publisher adapter returns an independently authenticated immutable revision and its members. For each requested alias compare authority, table UUID, ref, snapshot, schema and metadata identity. All requested aliases must match the same revision. Compare the effective grant per input at open. The file index, local SQLite alias and object-store CAS are optional publisher implementations. A record of distinct current-source lookups provides repeatability for that run. Cross-table transactional consistency requires separate evidence.
* **Request lifetime.** A new interactive statement may request a new source head. A retry of a committed run asks each worker to reopen the recorded pin. Recovering a winner takes zero new *selection* calls. Worker authorization, governed planning and storage reads still count. A newer grant generation requires explicit rebinding in a new selection. A retry under a changed viewer policy can return different authorized rows or a refusal. A full-state scan or a file rewrite supplies no change-feed or exactly-once sink capability.

The [qualification validator](../../../scripts/qualification/run_input.py) checks the record alone, or compares it with original request bytes using `--request`. For release records `--release` also checks the supervisor's independent manifest. A bare structural pass establishes wire compatibility. The SQLite implementation in the validator models host-owned recovery on a single machine. It commits the serialized assignment and its SHA-256 digest atomically and checks the digest before decoding a winner, including on replay. This catches accidental changes to resolved pins even when the original request left them open. The host must protect both the store and its writer. Anyone able to replace both values could forge a matching digest. Use a fresh database for this example. Legacy rows without a digest cannot establish a trusted winner. A host may implement this contract with a different durable store.

### Rust host entry points

The public `pgdatalake_core::catalog::run_input` module implements v1 decoding and offline identity checks. Decode the original bytes with `RunRequest::decode` before dispatching a resolver. Decode a candidate or recovered record with `RunRecord::decode`, then call `verify_assignment(&request, installation, run_id)` with the supervisor's values. For a fresh named release, also call `verify_release(&manifest)` with the authenticated publisher's immutable revision before committing the winner. An unversioned release name may select a revision once. An explicitly requested revision must match. A worker still obtains a fresh grant and reopens the recorded pin through its enrolled source. [Rust API](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/catalog/run_input.rs) · [Records and rules in the contracts crate](../../../src/backend/access/lakehouse/core/anvai-io-contracts/src/run_input.rs) · [External crate consumer tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/tests/run_input.rs)

**2026-12-14 · Signed releases.** The optional [01e signed profile](01e-catalog-run-design.md#signed-release-v1--2026-12-14)
adds `ReleasePin::check_request` before lookup and `ReleasePin::verify`
before assignment or retry. It requires a pinned revision and verifies
signature, manifest digest, run key, request and every requested alias
in one call. The existing lower-level membership check still assumes an
already authenticated manifest. Keep exact and current selection unchanged.

Version 1 uses positive signed 64-bit binding generations to match PostgreSQL `bigint`. Numeric field and schema IDs use canonical JSON integers, with zero written as `0`. Identifiers contain Unicode scalar values. An exact empty selection carries JSON null. Only an unresolved current or release request omits the pin. A serialized Rust record preserves these distinctions and the original request digest. Retain the original request bytes independently for replay.

### Direct catalog replay on the reference installation

The Rust worker opens a committed alias through `CatalogRunBinding::open`. The host supplies the original request, run key, enrolled authority, REST route, permitted S3 root, credentials and effective-principal grant check. The worker takes the ordered fields and pin from the verified record. This profile supports a retained snapshot on `main` with a `manifest_list_sha256` witness. An empty publication, static attachment, other ref, issuer-specific witness or governed grant needs its own adapter. [Rust worker interface](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/published_reader/catalog_run.rs)

One catalog load supplies the metadata location. The worker reads the scoped metadata once, checks UUID and root, follows the retained parent chain and binds the schema at the selected snapshot. An absent ancestor yields `pin_unavailable`. A missing main head in a nonempty head assignment, an inconsistent main ref, duplicate snapshot ID or cyclic main lineage yields `unavailable`. A schema or digest mismatch yields `changed_binding`. The worker hashes the same manifest-list buffer it parses before opening a referenced manifest. Both the metadata and the recorded manifest list use the reference reader's 8 MiB and four-second per-object limits. This witness relies on the publisher preserving Iceberg manifest and data objects at their referenced locations.

The host grant check runs before catalog I/O, after observation and planning, before opening the stream to the caller, and on both sides of a successful batch pull. A changed generation or revocation stops delivery and closes the stream. The host can signal cancellation during an in-flight read. Check for interruption after observation and after each successful grant callback. Cancellation during that callback discards a pending batch even if the grant remains valid. The host owns batches it already received. The installation supplies a direct whole-table grant or routes the viewer to governed execution. Replay reports an HTTP 401 or 403 on bounded storage reads as `denied`. The existing stock FDW exposes a failed bounded metadata fetch through SQLSTATE `08000` and its tenant SQL smoke exercises that compatibility contract.

| Local reference control | Observed result |
|---|---|
| Trino appended to a Lakekeeper Iceberg v2 table after the supervisor recorded its current selection. | Rust, PostgreSQL 19 stock FDW and Trino read the four parent rows `[10, 20, 20, null]` at the old pin and five rows including `30` at the child. Each Rust reopen issued one catalog GET, one metadata GET and one GET for the selected manifest list. |
| The worker received a superseded binding generation, a revoked grant at open, or a governed grant. | Each refusal issued zero catalog and object requests. Revocation during a data pull discarded the pending batch and subsequent pulls reported the terminal error. |
| The recorder returned HTTP 403 when the worker fetched metadata or the manifest list. | Both yielded `denied`. The traces ended at the first and second object request respectively. A catalog 503 yielded `unavailable` with zero object requests. |
| The supervisor expired the parent through the Lakekeeper commit API. | The parent returned `pin_unavailable` after one metadata read. The child still returned five rows. |

The local test used Lakekeeper image ID `ecb24b8390cc`, SeaweedFS `4b42c212543a` and Trino 484 `2704eb53935a`. The supervisor captured the current pin from Lakekeeper. The worker replayed that pin. The host grant callback and injected HTTP failures were fixture controls. To reproduce with the stock FDW test cluster and compose services running, pass the compiled `catalog_run_fixture` example path to the smoke. CI runs it in the stock PostgreSQL job. [Live smoke and receipt output](../../../src/test/lakehouse/fixtures/catalog-run-replay-check.py) · [Stock CI setup](../../../.github/workflows/datalake-ci.yml)

## Red/green smoke contracts

| Rule | Tripwire and required observation | Evidence available now |
|---|---|---|
| Wire and authority stay distinct | Feed a discovery definition to the run validator, a numeric or overflowing pin, duplicate alias, credential field, missing static digest or current-source request with a static resolver. Reject before resolver dispatch for invalid request bytes. A structurally valid candidate with the wrong projection or requested pin must never win a run. | [Wire, intent and refusal tests](../../../scripts/qualification/test_run_input.py) also validate the earlier discovery examples against their schema. |
| Both direct paths produce the same published rows | The fixture producer creates parent and child metadata. Use the actual PyIceberg REST client for config and loadTable, backed by an in-process HTTP response fixture, and StaticTable for local attachment. Advance the REST head. Resume the recorded run. Both paths still return the four parent rows, including a null and duplicate. A fresh catalog open returns the five child rows. The static reopen adds zero catalog requests. | [Cross-resolver smoke](../../../scripts/qualification/test_catalog_attach_smoke.py). The responder observes prepared HTTP requests. Table, manifests and Parquet files are real local files. Cloud, live REST server and Anvai runtime evidence have separate gates. |
| Unavailability has no implicit fallback | Return 503 from the current-source REST route with the old attachment on disk. The fresh catalog selection must fail. A separate exact-file request can still read the authorized parent. | Same cross-resolver smoke and [existing Rust catalog refusal cases](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_binding.rs). |
| A snapshot belongs to the enrolled ref | Append to an audit branch while main stays at its parent. Reading the audit pin by ID proves that its files exist. Request that pin through main and refuse before opening a scan. | The cross-resolver smoke walks the retained lineage from the enrolled ref. The static fixture hashes and parses the same metadata buffer. |
| Retries cannot move a committed selection | Race two first attempts using different candidate pins. Both see the one committed winner. Discard the first acknowledgement and recover using a new SQLite connection while resolution fails. Reject another intent on the same key. Reject corrupt stored state. A failed first selection leaves room for a valid subsequent attempt. | [Create-once and recovery smoke](../../../scripts/qualification/test_run_input.py) exercises independent connections and a synchronization barrier. |
| A named release stays coherent | Move an alias between two ordered reads and compare the outcomes. Substitute one member from a different release or a different publisher. Refuse the inconsistent candidate before persisting it. A committed release survives an unavailable publisher on retry. | [SQLite scheduling and physical failure controls](fixtures/test_embedded_resolution.py) · [Independent membership checks](../../../scripts/qualification/test_run_input.py). |
| Fresh grants govern each delivery | Revoke or rotate before observation, change a grant while resolving, present a governed-only grant to a direct reader, and substitute a wrong source pin. Refuse the direct handoff. At a protected provider verify two viewers, masking, source pin, protected output and zero original-object requests. | Direct callbacks use synthetic active grants. [06c replay](06c-governed-published-read.md) supplies the separate governed oracle. Live grants, mid-stream expiry and worker cancellation remain per-profile requirements. |
| Offline and derived data have independent lifetimes | Move the source after copying the warehouse, expire a pin with old metadata retained, reuse a column name, or rewrite identical rows. An offline offer must succeed on an isolated target using permitted files. Index rebuilds must bind field IDs and retain an explicit source pin. | [Five workload experiments](01c-embedded-workload-experiments.md#five-local-falsification-tests) · [Fresh-process read](fixtures/static_attach_smoke.py). |

The [docs sentinel](../../../.github/workflows/docs-sentinel.yml) runs these public controls on pushes and pull requests. From a Python 3.12 virtual environment at the repository root, reproduce the new gates with the commands below. The existing governed-read replay has its own step in the same job.

```sh
python -m pip install 'jsonschema[format-nongpl]==4.23.0' 'pyiceberg[sql-sqlite,pyarrow]==0.10.0' 'pyarrow==20.0.0'
python scripts/qualification/run_input.py specs/lakehouse/modules/fixtures/run-input-v1.json --request specs/lakehouse/modules/fixtures/run-request-v1.json
python scripts/qualification/test_run_input.py -v
python scripts/qualification/test_catalog_attach_smoke.py -v
python specs/lakehouse/modules/fixtures/static_attach_smoke.py
python specs/lakehouse/modules/fixtures/test_embedded_resolution.py
(cd src/backend/access/lakehouse/core && cargo test --locked --test run_input)
```

## Implementation order and promotion

**2026-12-31 · Wire case coverage.** For the current v1 file,
require 47 distinct nonempty names in both suites. Apply 41 cases
to both decoders, one to the request alone and five to the record
alone. Count completed checks per decoder. Reject unknown targets,
a duplicate name, an empty list and a missing side of a shared
case. Update the expected counts in both tests when adding cases.
The file SHA-256 remains
`151757f12c2396ea7d7ceef5847e7ad943e6ab706670f1964aac0452e71a519e`.

**2026-12-31 · Target identity.** Require both decoders for
each case except the six named single-decoder examples. Keep
these exceptions in the two test hosts, independent of the fixture
under test. Moving `valid pin null` to record only and extending
`duplicate witness value` to both preserves every total above.
Reject that swap in either suite.

The PostgreSQL baseline includes PR 259's managed Iceberg v3 pruning receipts at SF1 and SF10. They establish the physical file coverage for three date-band filters on the certified managed cut. Keep them as reader regression controls. A new catalog, embedded host or marketplace profile must still prove its own exact-pin results and grant behavior. Likewise, the reader reuse measurements in spec 23 inform request budgets only for the measured configurations. [Managed-cut scale receipts](02f-file-reader-dispatch.md#managed-cut-pruning-at-sf1-and-sf10) · [Reader reuse measurements](../23-reader-reuse.md)

| Slice and dependency | First implementation and red case | Exit to the next consumer |
|---|---|---|
| 1. Wire and host selection, 00/01/08 | Rust and Python read the same [wire cases](fixtures/run-wire-cases-v1.json). Both verify the original request, host key and named release membership. Rust exposes typed refusals. The host owns persistence and decides when to dispatch. | Run both suites on changes to the wire examples. Record the core revision and SHA-256 of the case file. A wire pass qualifies identity exchange. Gate 2 exercises source observation and authorization. |
| 2. Reference catalog parity, 01/02/06b | The direct Rust worker reuses one scoped observation through planning. The stock FDW and Trino agree at parent and child pins after a real Lakekeeper advance. | [Reference replay evidence](#direct-catalog-replay-on-the-reference-installation) covers a supervisor-selected current head and an exact child. Independent native head selection, delegated provider IAM and other table classes each need qualification. [Scoped SQL smoke](../../../src/test/lakehouse/fixtures/scoped-read-check.py) |
| 3. Embedded exact attach, 01/02d | The Linux static worker verifies the independently enrolled metadata digest and uses the catalog worker’s assignment, grant, physical planning and delivery checks. Both paths share the v2 delete and projection fixture. | The fresh Python worker retains Arrow arrays after reader close, fails on a missing second data file and suppresses delivery after revocation. The Linux Python wheel consumes the same wire assignment in a standalone worker and in an Airflow task. Static S3 and other operating systems need separate receipts. [Airflow SQL and Python example](../../../src/test/lakehouse/examples/airflow/README.md) [Local gate and reproduction](01b-serverless-catalog-attach.md#native-linux-directory-replay) |
| 4. Named releases and fan-out, host/01/08 | Implement an authenticated publisher index and a durable host run store as needed. Exercise conditional publish, reply loss, two competing writers and a worker retry after output. Assign disjoint, reauthorized splits to ProximaDB. | One release revision across all requested inputs, one winner before dispatch, independent retry/cancellation evidence and a tested sink policy. Object-store CAS and local SQLite earn separate receipts. [Serverless attach](01b-serverless-catalog-attach.md) |
| 5. Other catalog/storage cells, 01/06c/08 | Run the same oracle against Polaris, then Glue/S3. Follow with the Databricks, Snowflake, HMS, Azure and Google profiles in 09b. Record native versus projected Iceberg and discovery-only or governed semantics. Qualify each cloud storage backend on its own credentials, roots and version controls. | Module 06a can advertise a capability only with the cell's actual adapter/build, table class, host, auth mode, storage, operation, oracle, terminal results and trace. A managed writer still needs the independent 03/04/05 proofs. [Provider matrix](09b-catalog-integration-profiles.md) · [Release gates](08a-core-release-gates.md) |
| 6. Marketplace handoff, module 10 | Public core publishes versioned fixtures, signed release identity and profile receipts. Private `anvailake` pins the merged artifacts, replays the public request/record controls and verifies entitlement, current tenant grant and an authorized live canary. | Live placement, viewer isolation, cold start/drain, cost and marketplace onboarding are operator evidence. A tenant using the public reader locally can supply its own grant and run store. [Downstream handoff](10-downstream-handoff.md) |

Keep mock protocol, real local storage, native host, live provider and marketplace observations separately identified in each receipt. A new profile or semantic change must name the grounding authority, include one success and its discriminating failure, move the producer and consumer fixtures together, and negotiate a new version when an existing consumer would change its decision. Unexercised cells retain **NOT RUN**.
