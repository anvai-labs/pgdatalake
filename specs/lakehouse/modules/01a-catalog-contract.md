# Catalog discovery, table definitions and read admission

**2026-12-21 · Proposed extension.** [Plain Parquet resolution](09c-parquet-resolution.md)
separates a named dataset from an already pinned file set. The existing
Iceberg reader retains responsibility for snapshots and deletes.

**Proposed contract v1.0, 2026-12-10.** Keep the catalog interfaces and the published Iceberg reader in public `pgdatalake`. A Python job, PostgreSQL backend or ProximaDB worker should be able to link that reader locally. The private `anvailake` operator consumes the same release to deliver a marketplace service. The first deliverable is a read-only vertical slice from a catalog name to independently verified rows at one snapshot. [Provider research and pilot choices](09b-catalog-integration-profiles.md) · [Existing reader contract](02d-embedded-published-reader.md)

## One table from discovery to rows

Consider a search for `Sales.Orders`. Purview may return a scanned schema, Glue may return a crawler's definition, and an enrolled Iceberg catalog may hold the published table. Show each observation with its source and time. The user selects an enrollment. At execution the resolver asks that enrollment's authority for the table and snapshot, verifies both against the grant, and binds the schema used by the reader. This works for a user who already knows a table's name and has no permission to list the namespace.

```text
  PostgreSQL (stock FDW / fork)     Python job       ProximaDB / future host
  roles, SQL, transaction cut       job identity     identity, splits, residuals
                 \                      |                      /
                  +--------- host authorizes this open -------+
                                      |
             +------------------------+
             | optional browsing      | execute by enrolled binding + selector
             v                        v
     list / describe             scoped resolver (module 01)
     native or REST API          verify authority, UUID, scope, pin, schema
             |                        |
             v                        +-- direct --> pinned metadata + scoped I/O
     TableDefinition v1               |               -> 02/02d plan -> batches
     source and observed schema       |
                                      +-- governed -> 06c protected output
                                      |               -> qualified host adapter
                                      |
                                      +-- refusal  -> typed result to caller
```

The concrete starting point is `PublishedTable::new` plus `open` or `prepare`. Today its config enrolls one REST route, S3 endpoint, root and UUID. A blocking open accepts static storage credentials and a concrete snapshot. The bound REST implementation reads a bounded metadata pointer and checks its independently enrolled S3 scope. The reader already owns manifest planning, delete application, projected fields and retained batches. Introduce the provider interface at observation and scoped object access. Keep the current constructor as the reference adapter during migration. The governed path has its own evidence and output contract. [PublishedTable](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/published_reader.rs) · [ReadBinding](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_binding.rs) · [Bounded observation](01-catalog-storage.md#bounded-observation-for-enrolled-reads) The Linux static worker takes its root from a host-opened directory, validates one exact file and enters the same planner. [Directory replay](01b-serverless-catalog-attach.md#native-linux-directory-replay)

## Small interfaces and their owners

Use the [v1 request, selected input and conformance cases](01d-run-input-foundation.md) when implementing either side of these interfaces. A catalog can supply an exact pin as well as a current head. Each worker reopens the selected publication under its own grant.

An enrollment can also select an immutable metadata file on local disk or in an object store. The [serverless attachment design](01b-serverless-catalog-attach.md) supplies the same admitted snapshot with zero REST catalog requests and defines an optional persistent name index.

The host records which input the caller requested and when it may change. An exact publication survives a retry subject to retention and authorization. A named release binds a publisher revision. A current-source request consults the authoritative catalog. The [workload experiments](01c-embedded-workload-experiments.md) specify retry, multi-input and offline behavior for these selections.

These signatures describe observable behavior. Implement with ordinary Rust modules and inject only the capabilities a caller uses. The profile is selected from trusted local configuration. An adapter can implement discovery alone, exact reads alone, or both. An added REST provider typically supplies routing, authentication and capability data to one REST implementation.

| Interface | Inputs and result | Responsibility |
|---|---|---|
| `Discovery.list` | Scope, parent locator, namespace/table kind, limit, opaque cursor, cancellation and deadline → page of visible locators and optional next cursor | Bound pages and response sizes. Bind a cursor to the original principal, authority, parent and query. End on absent cursor, including after an empty page. Refuse a repeated/invalid cursor. Lists may change between pages. |
| `Discovery.describe` | Same discovery scope and exact locator → sourced `TableDefinition` or typed refusal | Describe what this authority can reveal. Retain partial/unknown metadata and case. List permission and describe permission are independently tested. |
| `PublishedResolver.resolve` | Live host context, enrolled binding, selector, deadline and cancellation → admitted snapshot or refusal | Return one module 00 pin, its verified metadata and a process-local scoped storage handle from the same observation. Module 02 consumes this value to plan files and deletes. |
| `GovernedPlanner.open` (optional) | Same grant plus required viewer, source pin and requested fields → 06c protected output or refusal | Use only the provider-approved plan and its expiry. A profile can expose the definition while declining this operation. |
| Scoped object access (01) | Live scope, immutable object identity, byte range, deadline and cancellation → bytes or error | Validate each metadata, manifest, delete and data read against the applicable enrolled and resolved roots. Apply credential lifetime to cache delivery. A catalog signer, storage credential source and scoped object reader can change independently. |

Listing, resolution and governed planning have separate capability entries. Eligibility for an operation requires the intersection of the installed adapter, qualified profile, requested table class and current principal's grant. Provider feature advertisements can narrow that set. Publish optional operations only after their own tests pass. A writer uses the existing CAS and recovery interfaces in modules 01/04/05. A reader never needs to implement commit, create or a fake success for an unsupported operation. Every implementation of a given read interface must pass the same pin, refusal and lifetime vectors.

The admitted snapshot is an in-process value scoped to this open. Its identity includes the binding generation, authority, UUID, ref, exact snapshot or explicit empty state, metadata identity and schema ID. The reader borrows the metadata and consumes the scoped handle to build a plan. Across a process boundary transmit only identities and requested field IDs. The receiving host must reconstruct a live capability for the same grant and pin. A test adapter implementing just `PublishedResolver` can drive file planning without a discovery service or SQL session.

## Portable table definition and source of truth

The [v1.0 JSON Schema](fixtures/catalog-table-definition-v1.schema.json) specifies the discovery result. It is safe to exchange within its authorized metadata audience. Names, column structure and even table existence can be sensitive. Cache a description per installation, authority, effective discovery grant, generation and locator with a bounded lifetime. Recheck visibility on delivery and on every new page. Redact opaque identifiers in public receipts.

| Part | Meaning and conflict rule |
|---|---|
| Source and name | `source` identifies the enrolled profile, authority, API and observation time. A provider revision and native object ID are optional and scoped to that authority. Keep catalog components, namespace components and table name separate. A dot inside a quoted name is data. Preserve provider spelling and apply case/quoting rules in the adapter. Map to a SQL name only at attachment. |
| Kind and representation | A table, view or materialized view can have an Iceberg, projected-Iceberg, provider-native or unknown representation. Preserve the reported format, e.g. Delta, and record a projection separately. A view's columns support discovery. Its definition cannot authorize reading its base tables. |
| Fields | Emit fields in source order. Preserve exact names, source type dialect and expression (including decimal precision/scale, timestamp semantics, nesting and element types), and required/optional/unknown nullability. Include stable field IDs only when the source provides them. An explicitly partial or unavailable schema can be displayed. At execution the Iceberg schema selected under the pin supplies field IDs, requiredness and type semantics. Module 05 of the [numbered specs](../05-types.md) owns their SQL mapping. |
| Layout and revision | When supplied, record observed partition expressions in source order with source-field IDs where available. Omitted partition information means unknown. An empty reported specification means unpartitioned. Iceberg schema/spec IDs and UUID in a description are observations. The snapshot's authoritative metadata, including per-file partition spec, sort order and delete semantics, drives planning. An HMS location, Glue VersionId, Purview GUID, Delta version or BigQuery etag cannot fill an Iceberg snapshot field. |
| Multiple sources | A discovery index owns its tags and observed schema. The native catalog owns its object identity and declared kind. The enrolled publishing authority owns the Iceberg UUID/ref inventory and metadata pointer. The metadata selected at the pin owns the execution schema. Conflicts remain visible as separate observations. A reviewed local mapping can link a discovery locator to a binding, and execution must revalidate that binding. Matching names, storage prefixes or similar columns cannot merge grants. |

For a complete schema, every reported field has a source type. For a redacted schema, emit only visible fields and mark it partial, or return an unavailable schema with an empty field list. The observation time says when the adapter saw the response. A source revision or provider-reported last scan time, when known, establishes separate freshness evidence. Treat native type expressions as data and quote identifiers at the host boundary.

Native extensions such as view SQL, arbitrary table properties, SerDe parameters, signed URLs and provider credential responses stay outside the portable description. The [examples and decision cases](fixtures/catalog-contract-v1.json) include a partial discovery record and a source definition for the embedded-reader fixture. The open cases start with the file's synthetic binding and vary the stated inputs. A null binding supplies no authorization. The raw-row oracle is the [renamed-projection-and-deletes vector](fixtures/embedded-reader-v1.json). The governed case checks dispatch and provenance. Its viewer-specific result oracle lives in the [governed-read vectors](fixtures/governed-read-v1.json).

## Read admission and failure semantics

1. The host authenticates the caller and resolves a current grant. An enrollment binds installation, binding ID/generation, profile/version, authority and token audience, catalog/namespace/table, expected UUID, allowed ref, storage roots and access mode. Keep credential material behind local handles. A remote description, receipt, cached plan or serialized split can identify a request. Only the host and provider can grant it.
2. Select the qualified route **before** accessing source objects. An explicitly direct profile needs positive evidence that direct access is permitted for the table and principal. A provider-required filter, mask or protected plan goes through 06c. Unknown enforcement semantics yield `unsupported`. If a protected plan fails, terminate the request on that route. On a revoked grant return `denied` before provider I/O. On a stale binding or replacement UUID return `changed_binding`.
3. For exact reads carry the requested signed 64-bit snapshot as a canonical decimal string on JSON boundaries. Qualify current-ref resolution separately and freeze it at execution. A moved head can still serve a retained explicit snapshot under the enrolled ref's selection rules. A missing required snapshot yields `pin_unavailable`. Only verified metadata can yield the module 00 explicit empty state. Distinguish absence of a table, denial and transient failure to the extent the authority permits disclosure.
4. Bind the pin's schema and enforce the host's projection by field ID. A rename can preserve an ID. A drop followed by a same-name addition cannot. If the snapshot's schema or projected Iceberg representation cannot be proven, decline the read. A governed plan must tie its result to the **source** UUID, pin, effective viewer and live policy context. Its output may have a different schema or temporary object identity. Consume it only as module 06c specifies.
5. Pass an opaque, live plan into the host's scan. Refuse credentials, roots or endpoint overrides outside enrollment before following them. Enforce expiry and cancellation through metadata fetches, cached reads and delivery. Scope refresh to the original grant and recheck its generation. A late failure ends the stream as incomplete. Preserve delivered batches and their release ownership. Report bounded retries for idempotent discovery or metadata reads within the deadline. Never silently reopen a scan at head.

Use the existing 06b statuses for scoped reads (`denied`, `changed_binding`, `pin_unavailable`, `unsupported`, `unavailable`), the existing catalog-not-found mapping where absence can be disclosed, and the host's cancellation/late-error mapping. Discovery can also report invalid cursor or unknown contract version. Map new reasons at the host boundary without reinterpreting v1 wire statuses. The schema describes 1.0 producers. An additive optional descriptive field can ship in a minor revision. A new authority, required field or changed pin/policy interpretation requires explicit negotiation and a new major. [Shared identities](00-integration-contracts.md) · [Scoped reads](06b-scoped-read-handoff.md) · [Governed reads](06c-governed-published-read.md)

**2026-12-14 · [Anvai Lake I/O](06e-lake-io-transition.md#component-and-format-boundaries).**
Keep direct immutable objects separate from table enrollment. New table
protocols own their pin semantics. A catalog adapter cannot select a raw
file fallback or turn a table read into a mutation.

## Repository and package boundaries

**2026-12-14.** This is the current ownership map. A future source move
requires the [06e gates](06e-lake-io-transition.md). Keep object proof
at scoped storage under the Reader. A catalog supplies pin evidence
without becoming a mandatory range server. Qualify native, REST, static
and governed access independently for each storage profile.

```text
  anvai-labs/pgdatalake (public)           anvai-labs/anvailake (private)
  ------------------------------           ------------------------------
  catalog contracts, schemas, fixtures     tenant enrollment and secret references
  REST + native discovery adapters         viewer delegation, placement and routing
  scoped object access, published reader   marketplace fulfillment, billing, support
  stock FDW / fork host integration        deploy and qualify a pinned public build
  host-neutral Rust API / Arrow boundary
                |                                       |
                +--- release digest, profiles, cases -->+
                |
                +--- local Python / ProximaDB / other consumers
```

The repositories have separate origins. The public core workspace declares the PostgreSQL license. Keep protocol adapters, including cloud authentication mechanics and refusal cases, buildable and testable there. Private workload identity setup, account IDs, tenant mappings, commercial terms and live qualification belong to the operator. The private consumer pins public revision and fixture digests via its existing `core-contract.lock.json`. Public CI can run entirely with public inputs. A future independent host can implement the same enrollment and grant interfaces itself. [Repository rules](../RULES.md) · [Public crate license](../../../src/backend/access/lakehouse/core/Cargo.toml) · [Release handoff](10-downstream-handoff.md)

| Consumer | Work at the host boundary | Acceptance |
|---|---|---|
| PostgreSQL | Resolve check-as role, foreign mapping, SQL types, interrupts and residuals. The managed TableAM additionally supplies the certified cut and overlays its local visible rows. | Existing stock/fork FDW pinned SQL, view mapping and rescan vectors. Compare the published arm alone across hosts. |
| Local Python | A thin binding accepts a locally enrolled provider and verified job identity, calls the blocking reader on demand, and exposes Arrow C Stream / PyCapsule with close/cancel and independently releasable arrays. A job can open an explicit pin with no running PostgreSQL or Anvai service. | Package smoke in a fresh Python process with only the catalog and store endpoints, project by ID, retain a batch past close, cancel a blocked pull, compare duplicates and nulls at the same pin. |
| ProximaDB or another Rust host | Its own adapter owns DataFusion or other planner integration, split assignment, residuals and bounded blocking workers. Reauthorize each worker's open against the same pinned plan identity. Use Rust Arrow types with a compatible lock or the Arrow C Stream boundary. | Cover every tile exactly once, match the serial row bag and zero-column count, cancel under backpressure and verify budget release. |

Keep host glue thin and independently packaged. The generic binding can be developed against the public API by a downstream host team. Propose shipping a reusable Python binding from the public workspace when qualified. Product-specific Python jobs and the ProximaDB engine adapter stay with their host. Start in the existing crate. Extract/publish a standalone crate after two hosts pass the portable oracle, per 02d. A provider addition should change its adapter, profile and tests. It should require no provider switch in `fdw.c`, a Python iterator, a ProximaDB planner or a Parquet decoder. [Embedded host gates](02d-embedded-published-reader.md#work-packages-and-integration-order)

**2026-12-13.** Use the [Reader Conformance Kit](reader-conformance.md)
as the explicit source for host fixtures. A candidate workspace ZIP tests
distribution without moving repository ownership. Catalog discovery,
authorization and retained-pin replay still need separate evidence.

## Dependency and delivery order

```text
  module 00 identity + spec 03 catalog protocol + spec 05 type mapping
                    |
                    v
  01 catalog/storage + 01a definitions/resolution ----> 08 shared vectors
                    |                                    |
          +---------+---------+                          |
          v                   v                          v
  06b direct grant      06c governed plan          09/09b profile evidence
          |                   |                          |
          v                   v                          |
  02 / 02d / 02f        protected output gate            |
  published reader            |                          |
          +-------------------+--------------------------+
                              v
                   06a + 08a release evidence
                              |
                              v
                   10 downstream lock -> 09a channel pilot
```

1. **Freeze the vocabulary.** Modules 00/01/08 review the descriptor schema, source examples and refusal cases. Run two independently authorized inventory clients against paged fake responses, including opaque names, missing IDs, redacted schema, duplicated entries, revocation between pages and stale-index results. A discovery-only provider must be usable without object credentials.
2. **Recover the reference profile.** Wrap the existing scoped Lakekeeper REST + S3-compatible path and preserve the current SQL and Rust API. Assert the same UUID, metadata identity, exact pin, projected types, row multiplicities, denied roots, request budgets and cancellation as the existing 06b/02d vectors. Reuse `observe` through planning so the wrapper adds no second table load. Keep existing writer and managed-cut tests green.
3. **Prove substitution.** Replay the identical host and exact-read vector against Apache Polaris with only the enrollment/adapter changed. Verify an independent engine at the parent and child. Implement Glue native discovery and one live Glue REST/S3 read profile next. Run schema drift, expired pin, required policy, wrong account, expired credentials and cold/warm denial controls before enabling the cell. Other discovery adapters can develop against the frozen examples in parallel. [Provider matrix](09b-catalog-integration-profiles.md)
4. **Join the hosts and the operator.** Use the 02d host tests and independent 06c governed oracle for each advertised mode. Module 08a records the artifact, source, profile and result. Module 06a publishes the capability manifest. The private operator replays module 10's consumer decisions, then performs the live tenant and marketplace onboarding in 09a. A positive discovery receipt, read receipt and marketplace entitlement each have a different consumer.

Managed visibility (module 03), writer recovery (04/04a) and mutations (05/05b) depend on their existing stronger proofs. Future native Delta or warehouse execution requires a format-specific planner or provider query contract and a new oracle. Catalog discovery can ship before either. [Physical file dispatch](02f-file-reader-dispatch.md) · [Qualification](08-qualification.md)
