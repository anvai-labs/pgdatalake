# Self-hosted core and downstream service boundary

**Owner** Core packaging (06) publishes artifacts and conformance inputs. Qualification (08) owns independent examples and release receipts. Hosted or self-managed operators consume them. A contributor must be able to build, test, attach an Iceberg table and exercise qualified core behavior from a public checkout without a cloud service account. The initial supported artifact is a read-only FDW for one released PostgreSQL major. A fork build is a separate artifact with its own compatibility matrix. This is a proposed distribution contract.

## What belongs with the database

| Core-owned, available to self-hosters | Downstream operator-owned |
|---|---|
| FDW, TableAM, heap/WAL ledger and upgrade SQL, scoped object/catalog adapters including AWS/Azure/GCP data-plane authentication, reader, writer, safe recovery, receipts, core telemetry and operator-callable controls | Service provisioning identities, tenant placement, fleet routing and admission, quota and billing policy, account-specific IaC, deployment, on-call automation and service SLO receipts |
| Reproducible builds, SBOM and third-party notices, capability schemas, public fixtures, local reference deployment and instructions for backup, fencing and safely resuming publication | Deployment inventory, private account IDs and topology, cloud credentials and incident logs, hosted release promotion records and marketplace/commercial materials |

A safety fix, snapshot proof or migration required to read a customer's own data belongs in core. The service calls the same documented contracts as a self-hoster. Catalog credentials available to a query cannot provision VMs. Installation, upgrades and support tests in core never reference private code, private CI secrets or an operator's infra state. Retain PostgreSQL and third-party copyright and license notices in distributed artifacts. Review the extension's own licensing and dependency notices before first independent binary distribution. [PostgreSQL license](https://www.postgresql.org/about/licence/)

The first concrete exchange is the [stock smoke receipt](10-downstream-handoff.md#stock-reader-smoke-receipt-v1). A matching example makes a candidate eligible for a hosted test. Artifact provenance and production admission require additional evidence.

## Release manifest and consumer handshake

Proposed mandatory manifest fields are `contract_major/minor`, core commit SHA, source and artifact digest (including platform/architecture), signer/builder identity, PostgreSQL major/build flavor, extension version and allowed upgrade predecessors, ledger/receipt schema versions, capability set, and version plus digest of fixtures and qualification receipts. Capabilities name the operation, catalog/auth, storage API and format/delete profile; absence means disabled. Wire snapshot IDs use lossless decimal strings. Keep local C/Rust ABI handles process-local. Expose stable SQL operations and sanitized result states to external consumers. Monitoring fields may be additive and optional.

The producer publishes a candidate artifact by digest and a provenance attestation. A consumer verifies the expected repository/workflow, digest, schema range and capabilities, runs the same fixture bundle, and records its own config/infra revision and receipt. Pin the digest through canary, rollout and rollback. Never select a mutable branch/tag at service startup. For an incompatible change publish a new contract major with fixtures and an explicit migration or refusal. For additive changes introduce optional fields with defined defaults; old readers ignore unknown optional fields and reject unknown **required** semantics. A deployment may support two versions during transition only if both pass a matrix test. [Artifact attestations](https://docs.github.com/en/actions/concepts/security/artifact-attestations)

**Independent red test** Try the stock package on clean released PG with only read capabilities, and a consumer requesting `managed_append`. Expect stock SQL install and published reads to pass and that capability negotiation to fail before startup. Substitute a wrong digest, architecture, PG major or unknown required contract version; emit no traffic or catalog mutation. A consumer can keep serving its previous compatible digest while capability negotiation fails. Test install N, N→N+1 upgrade, logical dump/restore and a mixed-version refusal. Binary rollback after a ledger upgrade is permitted only if the old build can read every live attempt and receipt. Otherwise quiesce, roll forward or restore/reconcile under fencing. Preserve unresolved attempts and payloads across upgrades. Include actual stock and fork receipts before labelling either deliverable supported.

**2026-12-29 · ScanUnit execution.** Apply the [06h version rule][v06a]
per complete Reader profile. A version must have both qualification
for the pinned artifact and support from the loaded executor. Omission
on either side disables it. This design adds no manifest fields,
execution support or release approval.

**2027-01-01 · Support record.** The capability set for scan units is the
[support record](06h-lake-io-frame.md#support-record-v1) of the qualified
build. The manifest holds it beside the digest of the binary and lists
the build settings that the record identifies by digest. No manifest
carries one yet.

[v06a]: 06h-lake-io-frame.md#scanunit-execution-versions

## Pre-release migration for scan preferences (2026-12-21)

Upgrade the [06l reader](06l-scan-controls.md) and its controller as a unit.

* Python local and Glue scans take one `read_preferences` argument.
  Replace the old standalone growth and decode keywords with
  `read_preferences=ReadPreferences(window_growth="bulk", decode_batch_rows=8192)`
  when those are the desired values. Omission inherits. The wheel,
  native library, comparison harness and caller must agree. Install a
  distinct version and record its digest if an earlier wheel was
  distributed. Never overwrite a distributed wheel under its old name.
* The PostgreSQL worker payload now contains `read` and a complete v1
  `preferences` record. The C function signatures are unchanged.
  Quiesce existing work, deploy the matching producer and consumer
  together and restart before comparing builds. Never replay a saved
  payload across builds. The [import regression](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/ffi.rs)
  checks rejection before any worker provider request. This applies
  to fork and stock packages.
* Leave pinned downstream binaries on their qualified capabilities
  until they have independently tested a pin update. For SQL comparisons
  record the loaded library digest, effective settings, source pin, cache
  state, participant counts and result digest for each arm.

## Anvai Lake I/O distribution boundary

2026-12-13

**Anvai Lake I/O** is the proposed public project for portable table and file
I/O. Reserve `anvai-lake-io` as a working repository name, subject to naming
and license clearance. Reader and Writer are independent capability families.
The first distribution exercise qualifies Reader inputs only. Preserve the
existing Rust crate, Python imports, SQL versions and adapter pins. The current
Rust workspace already includes a reader, Parquet emission, mutations, C ABI
and managed state. Its inclusion in a stock source package conveys no new
capability.

    Host admission, SQL, scheduling, visibility, recovery and commit policy
         | approved read                        | approved write
         v                                      v
    Reader                                 Writer (future portable surface)
    scan, tiles, predicate evidence,       batches, encoding, file statistics,
    deletes, validated range cache         output sizing and file receipts
         |                                      |
         +------ shared types, format rules, storage interfaces ------+

Keep PostgreSQL FFI, TableAM, FDW, WAL, transaction and ledger decisions in
pgdatalake. A host owns exact residuals and lifetime budgets. The range cache
remains optional under Reader. Preserve the private PG owner and separate
embedded authority domains in 21a and 23. A future node service needs its own
authenticated contract and measurements. Catalog adapters resolve evidence.
They cannot grant cache hits. Writer admission, file production, append,
conditional catalog commit and recovery each need independent gates under 05b,
05d and 07. Never infer any of them from a successful scan.

**2026-12-14 · [Anvai Lake I/O](06e-lake-io-transition.md#component-and-format-boundaries).**
List Reader and Writer separately under Anvai Lake I/O. Qualify by file
role, encoding, table protocol or direct input and operation. A shared
project version alone cannot establish a supported combination.

### Transition gates · 2026-12-14

[06e](06e-lake-io-transition.md) orders the in-tree split, paired host
qualification, release rehearsal and possible source transfer. Preserve
the public contract lock and add I/O provenance at consumption. Track
package version, SQL upgrade history and required wire semantics separately.
A host cannot infer the compiled Reader revision from its fixture directory.

### M1 source candidate

Package the **Anvai Lake I/O Reader Conformance Kit**, the combined
**Anvai Lake I/O workspace source** and **pgdatalake
PostgreSQL 19 FDW source** separately from one Git commit. Keep the existing
spec vectors as the oracle. The three crate-local run vectors are byte-exact
distribution copies. Reject drift during packaging. Preserve the internal
fixture layout for existing explicit-root consumers. Consumers pin an
independently obtained SHA-256 of the candidate manifest, verify the selected
archive before extraction into a new directory, and run the relevant checks
there. [Candidate commands](reader-conformance.md) describe the v1 entry points.
Unknown manifest versions require a new consumer. This unsigned source receipt
is an input to the release manifest above. It cannot authorize deployment.

Require one reader source identity and one fixture digest across independent
host builds. Record each binary digest, lock, build flags, ABI, platform and
observed capabilities separately. Retain existing downstream core and image
locks and add nested I/O provenance. Keep private deployment acceptance outside
public CI. Require two public hosts on the complete physical oracle in 02d
before proposing standalone extraction. Do not move an execution package
under 01k. Require separate Writer receipts before exposing a portable writer.

**2026-12-17 · Amended by [06h](06h-lake-io-frame.md).** The 01k deferral
covers the 01f to 01j scheduler, exchange, sharing and aggregate
packages. 06h moves only the ScanUnit contract (01g's descriptor with its
split ticket) and a narrow optional Frame into Anvai Lake I/O. The Frame
is a third optional capability family beside Reader and Writer, with its
own receipts and its own qualification.

## Superseded

**2026-12-17 · Two capability families and no 01k package move.** This
module listed Reader and Writer as the only Anvai Lake I/O families and
said not to move an execution package under 01k.
[06h](06h-lake-io-frame.md) adds the optional Frame family and moves the
01g ScanUnit contract into the Lake I/O contracts crate, because several
hosts need one portable partition contract for partition transforms. The
other 01k packages stay deferred.
