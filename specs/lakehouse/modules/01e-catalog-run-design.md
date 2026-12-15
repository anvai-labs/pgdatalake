# Catalog selection and restartable embedded reads

**Proposed read contract.** A notebook can read an approved export without a catalog server. A scheduled job can choose a published group of tables once and keep that choice across retries. A SQL statement can request the current catalog head. This design defines the boundaries and tests for these paths. It grants no new provider or release capability.

## One choice per logical run

```text
 Inventory client ---- describe/list ----> sourced table definition
                                               |
                                    user chooses enrolled inputs
                                               v
 Python job / scheduler / PostgreSQL / ProximaDB host
        | frozen request + installation + run ID
        v
   look up group ---- hit ------------------------------------+
        | new selection on confirmed absence only             |
        v                                                     |
   +-------------------+----------------+----------------+    |
   | exact publication | named release  | current source |    |
   | static or catalog | one revision   | live catalog   |    |
   +-------------------+----------------+----------------+    |
        | compare all members with the original request       |
        v                                                     |
   create group once ---- read and verify winning bytes <-----+
                                  |
                   dispatch key, group digest and alias
                                  v
           worker verifies assignment and current grant
                     /                           \\
         scoped direct access            governed execution
            |                                     |
   approved metadata and files              protected output
            |                                     |
   shared Iceberg reader -------------------------+---> host sink
```

A one-shot host can keep the group in memory. A restartable host retains the request and commits the group before dispatch. Table metadata, manifests, deletes and data outlive the compute that reads them. An on-demand server adds value only when the caller needs a server protocol or centralized policy enforcement. Starting a server for each immutable file attachment would add a second source of state to recover.

## Contracts and ownership

| Owner and dependency | Input and output | Invariant |
|---|---|---|
| Inventory adapter, [catalog and storage](01-catalog-storage.md) | Principal, authority, segmented namespace, name and cursor yield a sourced definition or page. Preserve native ID when available, kind, format, columns, types, nullability, observation time and omissions. | Keep names segmented. Bind cursors to the original scope. Move past empty pages with a continuation and reject repeated cursors. Discovery needs no object credentials. |
| Resolver, [shared identity](00-integration-contracts.md) and [catalog](01-catalog-storage.md) | Frozen intent and independently enrolled input bindings yield publication identities. | Compare authority, profile, binding ID and generation, UUID, ref, schema, pin, metadata witness and ordered field IDs where specified. Reject a replaced table, unsupported representation or unavailable pin. |
| Publisher verifier, host trust configuration | Publisher, release name and immutable revision yield one authenticated manifest. | Verify every requested member against one document before admitting any member. The publisher speaks for publication identity. The host owns access. |
| Assignment store, host | Installation and stable run ID identify the original request bytes and one winning record. | Only the committed group may drive workers. A retry of that key performs no new selection once the winner exists. |
| Execution host, [scoped](06b-scoped-read-handoff.md) or [governed](06c-governed-published-read.md) path | Winning alias plus current viewer and grant yield a scoped observation or a protected plan. | Recheck authorization on each attempt and during delivery. A governed denial ends execution without raw storage fallback. |
| [Published reader](02d-embedded-published-reader.md) and host | The reader consumes authorized Iceberg inputs. The host consumes typed batches and owns residuals, split scheduling and output recovery. | Apply field IDs, delete rules, cancellation and retained-memory limits consistently across hosts. The reader requires no scheduler or ledger client. |

Public code owns the portable contracts, reader and optional adapters. The deployment operator owns publisher enrollment, principal mapping, key rotation, tenant isolation and commercial entitlements. A local caller can supply those dependencies directly. [Downstream handoff](10-downstream-handoff.md) keeps release evidence and tenant activation separate.

## What the host freezes

1. Retain the exact UTF-8 JSON request bytes and SHA-256. Use one selector per group. Keep ordered projections and all alias bindings. A retry under the same installation and run ID must supply byte-identical intent. A backfill with changed intent gets a new key.
2. For an exact request, bind the requested snapshot and any required metadata witness. A static selection needs the digest of the stored metadata bytes and independent enrollment of its URI. Where the key can be replaced, retain the exact object version as well or refuse that storage profile. Keep the full referenced graph immutable for the retry window.
3. For a named release, authenticate the chosen immutable revision and verify every requested alias. For current-source selection, resolve the enrolled catalog at selection time. Multiple current lookups can observe different business cuts. A catalog outage cannot silently switch a new current request to an export.
4. Record one result per requested alias. Preserve canonical signed 64-bit snapshot IDs as decimal strings, including values above the exact integer range of binary64. An explicit null requires proof of an empty publication. Reject missing fields, duplicate keys, unsupported versions and changed bindings. Keep live credentials and signed URLs outside the request and record.
5. Check the group against its trusted key and intent on both insertion and recovery. Workers also compare the independently dispatched record digest and alias. A checksum alone cannot establish the publisher, grant or integrity of a writable store.

## First shared implementation

**Publisher identity.** Enroll the publisher and its Ed25519 public key outside the manifest. Scope the key to the expected publisher and release name. Sign the exact manifest bytes with a versioned domain separator. Verify before interpreting members. The signed object binds the publisher, name, revision and members. Each member identifies authority, table UUID, ref, snapshot, schema and metadata witness. Resolve only a revision the host approved through an independent input or authenticated index. A signature on an old revision proves no freshness. Start with an explicit revision. Mutable latest selection needs separate rollback and freshness rules. [Ed25519 verification](https://cryptography.io/en/latest/hazmat/primitives/asymmetric/ed25519/)

**Storage.** Enroll an independent, trusted assignment namespace. Only authorized coordinators may create records. Workers have read-only access. Use a collision-resistant key derived from a length-delimited installation and run ID. Store the original request and record together with a version and record digest. Bound envelope and manifest reads. Only a definitive missing key permits selection. A denied read, unavailable service, malformed object or oversized response stops the attempt.

**Concurrency.** Resolve outside the write transaction. Use a unique insert in local SQLite or a single conditional object create. For S3, require an enrolled store that enforces `If-None-Match: *`. After success, conflict or an ambiguous acknowledgement, read the original key and validate the winner before dispatch. A failed lookup leaves the run unresolved. Recover by key without overwriting a winner. A deployment must prevent deletion, expiry and unconditional replacement for the entire retry horizon. Exercise those permissions independently. [Conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html) · [S3 read errors](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)

This store coordinates read requests. It does not commit Iceberg data or replace [managed publication recovery](04a-publisher-recovery.md). A signed release cannot protect a ledger that permits an arbitrary writer to replace both request and record. Where the host cannot trust the store, require independent integrity and anti-rollback evidence before dispatch.

## Signed release v1 · 2026-12-14

**Trust inputs.** An operator supplies a valid publisher Ed25519 public
key (32 raw bytes) scoped to a publisher and release name. Independently
approve a nonblank revision and its exact manifest SHA-256 (32 bytes).
Obtain these values through trusted configuration or authenticated
dispatch. Never take them from the candidate. Pinning both revision and
digest detects two different signed bodies for the same revision. Reject
an unversioned request in this profile. The host owns key validation,
rotation, revocation, grant checks and protection against rollback of its
own configuration.

```
trusted release pin + original request   --> check selector before lookup
                                                    |
publisher bytes + detached signature  --> authenticate exact bytes
                                                    |
host key + record + request           --> verify assignment and all aliases
                                                    |
host store                             <-- commit group and retain proof
                                                    |
independent original pin + stored proof --> reverify offline on retry
```

**Signed bytes.** Use [Ed25519](https://www.rfc-editor.org/rfc/rfc8032#section-5.1)
over the ASCII bytes `anvai-lake-io/release/v1`, one zero byte and the
exact UTF-8 manifest bytes, including whitespace. Supply a raw 64-byte
detached signature. The approved digest covers the manifest alone.
Check both before interpreting the manifest. Bound the original request,
record and manifest separately at 1 MiB each before decoding. Limit
transport reads independently and budget decoded values per job.

**Manifest.** A JSON object has exactly `version` (integer 1), `kind`
(`release`), `publisher`, `name`, `revision` and a nonempty `members`
object. Each nonblank alias maps to exactly `authority`, `table_uuid`,
`ref`, `snapshot_id`, `schema_id` and `metadata_identity` with [01d](01d-run-input-foundation.md#wire-and-replay-rules)
wire semantics. Reject duplicate fields and aliases, noncanonical pins,
arrays in place of objects and malformed members even outside the
requested subset. Require every requested member to match. The signature
binds the publication. The original request and host assignment bind
projection order, generation and routing. Verify both before any insert.
Retain the original proof and recheck the stored winner on conflict
and restart. Refuse missing evidence and get a fresh live grant per open.

**Ownership.** The shared verifier performs offline admission only.
The host retains the independently pinned winner from [01d](01d-run-input-foundation.md).
An assignment identifies one logical input group. A native execution
journal such as [ProximaDB #2672](https://github.com/anvai-labs/proximaDB/pull/2672)
records distinct attempts, including incomplete attempts. Keep any link
to the original receipt private to that host. Do not share a SQLite
file with an exclusive attempt writer or infer permission to reselect
from an incomplete attempt. Conditional storage, exactly-once output,
data-file validators and package signing have separate gates.

## Conditional S3 assignment · 2026-12-14

An optional Python host adapter persists one signed release assignment
in an independently protected bucket. Scope the operator-supplied
client and bucket to one installation trust domain. Never derive
a route or trusted public key from stored bytes. The host supplies a
nonsecret scope ID binding effective principal, enrolled routes, policy
and generation. Change that ID on rebinding. Pin the bucket and current
enrollment independently throughout the retry window.

* Address a run by `anvai-lake-io/assignments/v1/` followed by lowercase
  hex SHA-256 of the installation and run ID in order, each encoded as
  a big-endian u32 length and UTF-8 bytes. A different intent for that
  key must fail. Require raw, unversioned full-object GET and conditional
  PUT to the same authoritative namespace. Reject delete markers.
* Store the ASCII prefix `anvai-lake-io/assignment/v1`, a zero byte,
  raw SHA-256 of the UTF-8 scope ID, raw SHA-256 of the record bytes,
  three big-endian u32 byte lengths, then the original request, record,
  manifest and fixed 64-byte signature. Enforce the signed profile's
  bounds. Verify the byte count and perform a bounded EOF read to
  complete SDK checksum validation. Reject trailing bytes or any
  transport error. Recheck scope, intent, record digest, signature,
  assignment and membership.
  The stored digest detects accidental record changes before dispatch.
  Trust the writer and prevent replacement through retention. An attacker
  who can rewrite both fields can recompute a checksum.
* Only a definitive NoSuchKey 404 permits resolution. Verify before
  conditional create. Use `If-None-Match: *` on every PUT. Reread the
  winner after success or 412. For transport failure, 409 or any other
  error stop without dispatch. Retry from lookup on the same store.
  Never repair a bad winner by selecting again. Supplying a valid
  signature cannot authorize an unconditional rewrite.
* The scheduler retains the first winning object's SHA-256 independently
  and authenticates it on dispatch. Workers may only read and must check
  that original digest before decoding. Use separate read-only clients.
  Enforce grants independently. Operators must prevent delete, lifecycle
  expiry and unconditional writes through retention. A client-side test
  does not certify those controls or a hosted service.

## Local Glue selection · 2026-12-14

The optional Python host adapter covers one direct Glue input on main,
exact or current, with mandatory publication evidence. Keep SQLite out
of the Reader. Keep named releases and multi-input requests on their
own admission paths until the entire group can be verified.

```
trusted resolver + enrolled scope
             |  validate assignment and publisher evidence
             v
 private SQLite (installation, run ID)  <--- competing coordinator
             |  insert once, read back the committed row
             v
 scheduler retains first receipt independently
             |  authenticated dispatch of scope and receipt
             v
 read-only recovery -> grant + Glue + live inventory -> conditional reads
```

Provision once on a local locking filesystem. Only the coordinator
may write. Before a resolver call, decode the original request and
check its selector, alias, catalog route and enrolled identity as in
[01d](01d-run-input-foundation.md#rust-host-entry-points). Resolve after
a definitive miss outside the transaction.
Commit original request, record, bounded sidecar and receipt together.
Cap request and record at 1 MiB each and wire evidence at the smaller
of the independently enrolled limit and 16 MiB. SQLite filters each
field separately, replacing an oversized or wrongly typed blob with
NULL. Other bounded fields can still reach Python. Reject an invalid
row without resolving again. Check the receipt in Python and verify
assignment and evidence semantics in Rust before returning a winner.
An unavailable database or uncertain commit stops dispatch. Retry by key on the same
authoritative database. A losing resolver must validate the stored winner.

Bind a versioned SHA-256 receipt to exact request, record and evidence
digests, principal, route, alias, run ID, enrollment and limits. Dispatch
only after independently retaining the first receipt. After dispatch
always recover with that original pin, including on coordinator retries.
Never refresh it from the database. A valid older database for the same
intent must fail. Protect the store before first dispatch and protect the
scheduler independently throughout retention. Neither simultaneous
rollback nor a compromised coordinator is detectable here.

The resolver authenticates the candidate and its complete inventory.
Preflight checks assignment, publication identity, root and validator
syntax offline. Only open checks the actual unpruned inventory, current
grant and provider responses. A failure at open cannot select a new cut.

## Dependency order and acceptance tests

| Milestone | Depends on | First failure to reproduce and exit evidence |
|---|---|---|
| 1. Identity and discovery | Modules 00, 01 and [08](08-qualification.md) | A view or native Delta table can be described without raw access. Reject a discovery response used as a scan. Verify exact pin, duplicate-key and wrong-generation cases across host languages. |
| 2. Local selection and scans | 1, modules 02d and 06b | Race coordinators at two revisions. Reject a mixed group and a valid checksum for another run. Kill the committer after insert. Recover with the publisher offline and reproduce typed rows, nulls and duplicates in Python and single-user PostgreSQL. Revoke access before replay. |
| 3. Authenticated release | 2 and independently enrolled publisher key | Change a signed byte, publisher, revision or member. Invalid input must create zero assignments. Verify one accepted multi-table release and a retry without new publisher calls. |
| 4. Shared assignment | 3, module [09](09-cloud-profiles.md) | Start with AWS Emulator S3. Race different candidates, lose the winning reply, retry with changed intent and deny a lookup. Require a single surviving group, no unconditional writes and no dispatch from uncertain state. An emulator that ignores preconditions fails this profile. Repeat independently on hosted S3, Azure Blob and GCS before enabling each. |
| 5. Distributed workers | 4 and host split ownership | Prove disjoint complete splits in ProximaDB. Terminate a worker after partial delivery. Verify cancellation, renewed grants and idempotent or discard-and-replace sink behavior. Stable input alone cannot prevent duplicate output. |
| 6. Marketplace activation | Each offered operation's own evidence, [08a](08a-core-release-gates.md) and [10](10-downstream-handoff.md) | Bind the released artifact, table class, store, delegation and host. Test same-name tenant isolation, expiry and a live canary. Only distributed offerings depend on milestone 5. |

Catalog adapters can progress independently after identity is fixed. Use Lakekeeper as the direct-read reference, Polaris as a second REST implementation, native Glue with S3, Unity Catalog OSS and ProximaDB xCatalog as distinct installations. Separate native Iceberg, projected Iceberg, definition-only and governed operations. A Delta projection needs evidence tying it to the claimed Delta version. Managed Unity, Snowflake Open Catalog and Horizon, Hive Metastore, Azure and Google catalog services each need an independent profile. Static Blob or GCS reads establish no catalog capability.

For every profile record the build, service version, authority and access mode, actual table class, requested and observed pin, independent row oracle, request counts and refusal outcomes. Distinguish fixture, emulator, local runtime and hosted results. Keep unexecuted operations explicit.
