# Exact-pin read enrollment

**Proposed conformance contract v1.** A self-hoster must be able to use the PostgreSQL and storage checks independently. This first slice covers resolving one explicit snapshot for one read-only relation. At PR #47 the FDW calls `GetUserMapping(GetUserId(), ...)`. Passing the stock package smoke alone cannot establish which mapping a view uses, or that a warm cache respects revocation. The shared fixture runs a provider model. Live SQL, storage instrumentation and a downstream login are separate gates. [FDW mapping](../../../src/backend/access/lakehouse/fdw.c) · [Decision cases](fixtures/scoped-read-v1.json)

| Owner | Input → result | Durable state and failure boundary |
|---|---|---|
| SQL/packaging (06) | PostgreSQL-authorized relation access, effective mapping and enrolled binding generation → scoped lookup request | Persist the local relation/server/mapping association and binding ID/generation. Derive the check-as identity from PostgreSQL permissions at each relevant access, including planning and prepared execution. The user of a view still needs the privilege to invoke it. Revocation, mapping change, role change or reattachment invalidates prior eligibility. A client-supplied role name cannot establish identity. |
| Catalog/storage (01) | Scoped lookup + explicit snapshot string → `pin`, `denied`, `changed_binding`, `pin_unavailable`, `unsupported` or `unavailable` | Bind catalog authority/profile, table UUID, ref, approved storage roots and credential scope. Check the independently configured root and catalog-resolved root for every referenced object before fetching or returning cached bytes. Credential rotation and changed binding require a new generation. Preserve the requested ID on retries. |
| Downstream consumer | Independently read current grant + exact requested pin + observation over a trusted channel → eligibility for an authenticated SQL canary or a refusal | Resolve the grant from the authenticated principal and installation. Bind ID and generation must stay unique across reattach, restore and credential rotation within that installation. Keep the current route/credentials independent of sample evidence. A stale positive observation cannot revive a replaced or revoked grant. |
| Qualification (08) | Same case IDs, provider trace, consumer decision and independently observed SQL result → profile receipt | Archive both revisions, runtime digest, profile, binding generation, requested and observed pin, access outcomes, row multiplicity and request counters. Only the live gate can establish isolation for that combination. |

## Ordinary SQL mapping evidence

The stock PG19 fixture exercises an owner-rights view and a security-invoker view over the same pinned foreign table. The caller has SELECT on both views. Initially only the owner has a working mapping. On the PR #47 build the authorized owner-view read failed with `42704` for the caller. The corrected ordinary FDW scan passes the plan’s check-as identity into option resolution at execution and uses local statistics for sizing. With generic prepared plans, the owner view succeeds, the unmapped invoker view is refused, adding the invoker mapping enables it, and dropping the owner mapping makes its next execution fail. The surviving invoker view still returns exactly `[10,20,30]`. The additive stock receipt check is `view_mapping_roles`. [Live fixture](../../../src/test/lakehouse/fixtures/stock-fdw-check.py)

## Remote byte-cache authorization

Whole objects and ranges cached from a network store are reusable within one open storage handle, including its clones. A newly opened handle must fetch through the object store again, even when it uses the same credentials and object key. Cache keys contain a process-local handle identity and no raw credentials. This narrows reuse because bytes that remain immutable can still become inaccessible after a provider policy change. On last clone release each participating block cache evicts that remote handle's entries. A fresh handle cannot reach them. Local root entries retain their separate lifetime. [Cache ownership and counters](../15-staged-writes-and-caching.md#62-layer-1-immutable-bytes-block-cache-the-big-win-and-the-safe-one)

The 2026-11-27 foundation audit restored handle scope in the shared storage layer. A loopback S3 provider test warms an object and a range, observes two hits from a clone, then returns HTTP 403 on both reads from a fresh handle using the same credentials. The test records four HTTP requests and seven fetched bytes. The bound server pilot below adds a SQL fixture that warms two roots in one backend and checks both a database-side refusal and a fresh storage authorization failure. [Cache provider test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/cache.rs)

## Catalog and storage routes

A catalog can return the expected table and snapshot while a client
cannot open the manifest list. For example, a warehouse can advertise
a storage host known only inside the service network. Diagnose this
from the environment that runs the scan, including worker containers.

1. Check the catalog route, table UUID, schema and requested snapshot.
   Distinguish catalog discovery from the configuration returned with
   a table. Record the source of the effective storage endpoint.
2. Check name resolution, port, TLS and signing region for the storage
   route. A client using remote signing still needs to reach storage
   for object reads. Use a warehouse endpoint reachable from the
   intended clients, or configure an approved route before signing
   where the client supports it. Preserve the approved table root.
3. Read a known nonempty projection at that pin. Observe the object
   requests for the manifests and data, accounting for caches. A
   metadata count can skip data entirely. Check the typed rows against
   an independent reference. Repeat in each client with its own grant.
   Keep credentials, signed URLs and private routes out of receipts.

### Where each client gets its route

- The ordinary PostgreSQL REST reader merges catalog configuration
  defaults, then overrides, then explicit client settings. The
  server's `s3_endpoint` wins over the catalog configuration. The
  ordinary load in `table_reader.rs` builds storage options from
  that merged configuration without applying the table response's
  `s3.endpoint`.
- The [bound server](#bound-server-pilot) and the Rust
  [published reader][rust] use enrolled catalog and storage routes.
  Keep the configured endpoint even when the table response advertises
  another. The [scoped fixture][scope] exercises conflicting routes.
- The project's embedded Python `scan_s3` binding takes an endpoint,
  region and credentials. The host supplies a metadata resolver. A
  separate PyIceberg client using a REST signer can have different
  routing and authorization. Check each client separately.

For the bound PostgreSQL, Rust and embedded Python S3 readers, use
an HTTPS storage origin without a path beyond
`/`. The HTTP exception requires a literal loopback IP address.
A shared result requires agreement on the admitted table, snapshot,
projection and visible rows. Each deployment must still verify its
own route and access.

[rust]: 02d-embedded-published-reader.md#owned-visible-batches-in-rust
[scope]: ../../../src/test/lakehouse/fixtures/scoped-read-check.py

## Bound server pilot

The v2 REST and S3 pilot accepts four additional foreign **server** options. Use `expected_table_uuid` for the canonical lowercase table UUID, `storage_root` for the exact canonical `s3://bucket/table-directory`, `catalog_prefix` for the approved REST route prefix (an explicit empty string selects the unprefixed route), and `s3_region` for the signing region. If any of these options is set, the server requires all four plus its configured `endpoint`, `warehouse` and `s3_endpoint`. The effective PostgreSQL role supplies both static S3 credentials through its user mapping. An attachment supplies the exact snapshot ID through `snapshot_id` or a native exact selector. Existing servers without these options keep their previous behavior.

Provision a server for one enrolled table. Keep server ownership and the source of the UUID, directory and routes under the operator's control. The foreign table owner can choose a locator and pin but cannot remove server scope through table options. Bound servers are read-only FDW inputs and managed table resolution refuses them. HTTPS is required outside the numeric loopback test profile. Bound reads skip catalog profile discovery, ignore storage overrides returned by the load and follow neither REST nor object redirects. Ambient HTTP proxies and AWS credential fallback are outside this profile.

The reader checks the metadata object against the approved directory before opening storage. It compares the loaded UUID and exact table directory before opening manifests, then checks manifest lists, manifests, data and delete objects before use. Canonical S3 path components consist of ASCII letters, digits, periods, hyphens and underscores. Empty or dot segments and escaped components are outside the pilot profile. A bound read rejects a missing snapshot before manifests and never falls back to the latest snapshot. The pilot proves an exact pin within the enrolled table. Ref ancestry and the current service grant generation remain responsibilities of the joined admission gate. SQLSTATEs at the bound session boundary are `42501` for a denied object location, `55000` for a changed table UUID or root, `22023` for an absent snapshot, `0A000` for unsupported binding, and `08000` for provider or decode failure. A missing PostgreSQL role mapping still uses `42704`, separate from an absent snapshot. Option validation retains its existing SQLSTATEs.

Bound scans load one [bounded metadata observation](01-catalog-storage.md#bounded-observation-for-enrolled-reads).
The HTTP outcome determines the SQL result before storage opens. A catalog
`404` yields `42P01` for a missing or concealed relation at the enrolled route.
A catalog `401` or `403` yields `42501`. A catalog `5xx` or a transport failure
yields `08000`. The client uses the enrolled route once and discards pointers
in error bodies. A missing pin remains `22023` after a successful table
observation. A new statement after recovery resolves the same configured pin.

The same observation supplies the chosen snapshot, manifest list and logical
schema. Multiple entries for the requested snapshot ID return `08000` before
manifest access. A single-schema observation accepts a snapshot that omits `schema-id`
and allows the legacy Parquet name lookup for fully untagged files. With schema
history, the snapshot must identify a known schema. The planner admits
top-level rename and reorder, since the manifest can contain files written
under different schemas.

For schema evolution, consider every lower-ID schema and every schema
recorded by a retained ancestor of the requested pin. A catalog may reuse
an earlier ID when a drop restores a previous schema. A higher-ID schema
outside this ancestry supplies no evidence of a missing column. Stop at
an expired parent. Reject duplicate snapshot IDs or a parent cycle in the
evolved profile with `08000` before manifest access.

Each field of the selected schema must keep its type and requiredness
wherever it occurs. An earlier schema may lack a field if that field is
optional and has no initial default in any retained schema. Files missing
its ID read NULL. A required or defaulted addition or a change in type or
requiredness returns `0A000` before manifest access.

A field absent from the selected schema stays outside the projection.
After manifest planning, resolve every referenced equality ID against
the selected schema or its applicable history. An unresolved ID returns
`0A000` before the first data or delete payload read, even when an earlier
delete has valid keys. Retain only dropped IDs referenced by equality
deletes. For each such key, use the name from the highest-ID applicable
schema as an internal label. Require a positive 32-bit ID, a stable type
and requiredness across applicable schemas, and no initial default.
Supported types are boolean, int, long and string. Refuse an ambiguous
label shared with a selected field or another carried key. These checks
return `0A000` before any data or delete file opens. The parallel plan
includes the same private fields. A file lacking a key reads NULL for
that component, which matches a NULL equality key ([spec 05 §4](../05-types.md)).

File metrics and partition predicates use the selected schema. Scoped
row-group pruning and row filtering use only projected columns. An
independent predicate or join hint that names a private key supplies no
evidence for skipping rows, including on a parallel worker.

A missing current schema, duplicate schema IDs, or
ambiguous logical field names or IDs return `08000`. This includes a
top-level ID of the selected schema used by a nested field in any retained
schema. Reject it before reading the manifest list, even with pruning off.
An absent root would read as NULL while the nested field's null count
could exclude that file. The evolved profile uses
the selected schema for projection and pruning and requires
physical IDs and exact types in Parquet for every field it has, save the
ones the admission named as possibly absent. A data file open failure returns
`58030`, except that a file the store reports as not there returns `LD001`
(2026-12-25, [retention](retention.md)). Managed cuts require a single schema and explicit matching IDs for
the snapshot and enrollment. [Iceberg snapshot fields](https://iceberg.apache.org/spec/#snapshots) · [Managed visibility](03-managed-visibility.md)

A malformed, oversized or stalled catalog response stops before any storage
request. A metadata object that exceeds its wire or gzip budget stops before
any manifest request. The read returns `08000` when a metadata wire, expansion
or deadline check fails. A fresh statement resolves the approved route and
observes metadata again for the same pin.

The native CI fixture runs on stock PostgreSQL and the fork. It creates two v2 tables with distinct UUIDs under separately authorized SeaweedFS prefixes. Trino independently verifies the exact parent `[10,20,20,30]`, delete-bearing child `[10,20,30]`, and sibling `[90,90,99]` at their recorded snapshot IDs. Two PostgreSQL login roles reuse generic plans through direct SQL and owner-rights or security-invoker views. The test warms the sibling root in the first role’s backend through an authorized owner view. Returning that table’s metadata location for the first role’s pin fails with `42501` after one allowed catalog load and zero object requests. Changed table identity and a missing snapshot stop after the metadata GET. Both redirect canaries receive zero requests.

The same fixture remaps each role in turn to the other root’s valid S3 key. Each statement returns `08000` after one SeaweedFS HTTP 403 on its own enrolled metadata object. The recorder forwards the original SigV4 request and independently counts requests and fetched bytes. Switching to the replacement mapping reads the original pin and multiplicity using the replacement key, both in the warm backend and on a fresh connection. Dropping the mapping yields `42704` with zero catalog or storage requests for the affected prepared plans. The other role still reads its own pinned rows.

The schema fixture requires `08000` and one metadata GET for a duplicate pin.
It requires `0A000` and one metadata GET when a pin omits its
schema ID, identifies an unknown schema, or observes an added field with a
default or a type promotion. The fixture reads a drop and reuse of the
same name under a new ID, with one metadata GET per case. It compares
rows and counts with Trino across rename, append, drop and name reuse.
A separate fixture writes an equality delete on field 3 in schema 1,
then restores schema 0. Both snapshots reference the same files. Trino’s
parent result supplies the expected child rows. PostgreSQL must apply
the delete on both pins and refuse projection of field 3 at the child.

The catalog recorder tests the mapped token and allowed route and uses live Lakekeeper responses. The fixture exercises provider prefix policy, SQL mapping rotation and revocation in a disposable, self-hosted profile. Service-issued grant generations and authenticated Lakekeeper, hosted login and cloud IAM qualification remain release gates. [Scoped read fixture](../../../src/test/lakehouse/fixtures/scoped-read-check.py)

The 2026-11-27 stock PostgreSQL 19 release run used Lakekeeper, SeaweedFS and
Trino 484. Trino independently matched the parent, child and sibling row
multisets. HTTP 401, 403, 404, 500 and 503 recorder responses each stopped after
one catalog request and zero object requests. Prepared reads exercised
credential rotation and revocation. The running fixture's failed S3 key probe
was isolated by starting Trino from the tracked catalog settings while
retaining the same Lakekeeper and SeaweedFS services.

## Observation and decision

The fixture encodes a provider observation as JSON. A positive observation has integer `version: 1`, `status: "pin"`, `binding_id`, positive integer `generation`, `mapping_role`, canonical lowercase `table_uuid`, `ref` and `snapshot_id` as a canonical signed 64-bit decimal **string**. Binding ID scopes the full enrolled authority, storage roots and credential identity, which need not appear in the observation. Scope it to the installation that issued it. Config, authority or trust-domain changes require re-enrollment. The examples use symbolic role identities. A deployed adapter must also distinguish a dropped/recreated role or mapping by changing the generation. A negative observation carries just version and status. V1 is an offline interoperation format. The online adapter and SQL diagnostics still require implementation.

Consumer decision order for v1:

1. Read the authoritative grant for the authenticated request. A revoked or missing grant returns `denied`, even if a previous pin is cached. An unavailable grant store cannot authorize a canary.
2. Validate version, status and the typed fields required for that status. An unknown version returns `unsupported_contract`. A malformed result returns `invalid_evidence`. Forward a recognized negative status without an automatic change of pin or authority.
3. Match the positive observation to the current binding ID, generation, mapping identity, UUID and ref. A mismatch returns `changed_binding`. Then require the exact requested snapshot string. A different ID returns `pin_mismatch`. Only a complete match returns `eligible_for_pinned_canary`. That outcome authorizes a test decision; a serving backend still enforces PostgreSQL privileges and its current binding.

The provider model starts with direct access to the fixture grant and a cold catalog. Case overrides control the session/check-as roles, SELECT privilege, available generation, catalog result and object scope. `catalog_calls` counts logical loads in that one-table, no-retry fake. `cache_hit` seeds the live object-cache condition for the joint test. Construct downstream inputs from the base grant, requested pin, the expected provider status and the case patches. A `consumer_grant` of null represents revocation after lookup. A `reply_patch` deliberately changes the observation in transit between the two test doubles. Implement each side against the file independently. Change status precedence or field meaning only in a new major; additive optional fields can be ignored.

## Joint gate and order of work

1. Freeze the fixture, implement 06 role selection and 01 object scoping against fakes, and let the operator implement its refusal policy on the same cases. Core owns the SQL callback and credential-generation invalidation. The operator owns selecting the live grant and obtaining an authenticated provider observation. Both qualify the trusted mapping of installation plus binding ID before composing them.
2. Create separately authorized tables named `orders` under sibling prefixes such as `a/orders/` and `a/orders-old/`. Record two real UUIDs, parent and child snapshot IDs. Prime the second root's metadata and object cache with an authorized read. Run both normal and prepared queries with the first role, through direct access, owner-rights views and security-invoker views. Revoke between PREPARE and EXECUTE and between observation and canary. Recheck at executor start and before using cached data. A denied request returns no rows, no sibling cache bytes and **zero** catalog requests using the forbidden identity or object requests to the sibling root. Authorized discovery can still load its own catalog. Count SDK requests by principal and root using an independent recorder.
3. An allowed canary compares exact parent `[10,20,20,30]` and child `[10,20,30]` with an independent reader. Alias the catalog name to another UUID, expire the requested pin, rotate credentials and stall the catalog. Require the named refusals, no implicit latest-snapshot retry and zero forbidden calls. Report any in-flight query separately. A revocation boundary for a new statement does not retroactively retract rows already delivered. Alongside stage, case ID and version, record cache state, permitted and forbidden request counts, bytes, rows, durations and sample count. Repeat per real cloud profile. [Storage scoping](09-cloud-profiles.md) · [Operator handoff](10-downstream-handoff.md)

S2 unblocks a live pinned-reader admission test. Managed publication, writer failover and COUNT optimization can proceed on their own contracts. Passing the v1 model gives no permission to expose a route or advertise a latency target.

## Proposed scoped instance admission · 2026-12-13

[Spec 23 §6](../23-reader-reuse.md#scoped-range-admission) defines the
only proposed exception to fetching every new scoped range. Resolve
mapping, grant, table, snapshot and roots for each scan. Validate each
retained object separately before any bytes are served. Keep the active
handle private to its statement. Use a single demanded data object
with an observable, nonempty result. Fill the owner, close the statement
and prove an instance hit with the same binding in a second statement.
Record the provider request and a positive served-byte delta. Exercise
three independent failures from a confirmed warm state.

* Deny only the signed one-byte validation of that data object. Leave
  the mapping, host grant, metadata, manifests and deletes authorized.
  Require the recorder to see the expected object, range, condition and
  403. Fail the SQL statement without serving payload, publishing a fill
  or retrying as a different authority. A metadata denial cannot pass.
* Revoke the adapter grant separately. Require refusal before a data
  lookup, provider data request or result delivery.
* Replace the data with different bytes of the same length under the
  same key. Check refusal on the warm validation and, with independently
  trusted generation evidence, after owner eviction. Require a changed
  generation to fail even if the new bytes decode to identical rows.

Repeat across hot and disk hits. A provider-only probe cannot certify
SQL admission.

## Conditional ranges for a future cache

The scoped FDW pilot resolves storage credentials from the effective
PostgreSQL user mapping. Catalog-issued credentials are a separate
profile and need their own qualification. Preserve the current
per-handle cache boundary while qualifying the conditional data path.

The D0 Rust fixture opens a fresh bound S3 handle for each `bytes=0-0`
request. A loopback recorder checks the exact object path, credentials
used to sign, signed range and conditional headers, and request count.
Keep 304, 403 and 412 distinguishable as `NotModified`,
`PermissionDenied` and `Precondition`. A valid 206 carries one byte,
the exact range, the full object size and the new validator. On the
initial conditional response, the SDK refuses a full 200 or a 206 with
a different range. This fixture qualifies initial wire responses.
Authorizing reuse requires the separate execution and generation proofs.

An independent real Garage 1.1.0 probe on image
`sha256:fdb8272fcbe643eef830ee17874d5d4ed623a86501f1acbac8012583113b1c26`
used a synthetic, unencrypted object and static SigV4 credentials. Its
matching GET, changed validator, unchanged-key revocation and stale
`If-Match` returned 304, 206, 403 and 412 respectively. The 206 returned
one byte. This is a provider receipt for that image and credential path.
PostgreSQL denial, encrypted objects and a catalog-issued credential
path require separate receipts before reuse on those paths.

At the future reuse boundary require an exact, bounded body as well as
valid range headers. Check validator, representation and known object
length. A conditional status alone establishes neither binding nor
snapshot membership. Never turn a provider refusal into an ordinary
cache miss and retry with a different authority.

The ordinary remote ranged read checks the length of the logical stream
delivered by the SDK against its validated range before the per-handle cache
can fill. The SDK can normalize resumed reads internally. This check measures
delivered bytes, while independent wire qualification measures each response
and provider attempt. The
malformed-response fixture advertises one byte and sends eight, then
sends zero. Both attempts fail without filling the cache or incrementing completed
range operations. An exact one-byte retry counts one completed range,
fills one entry, and the next read uses it without a provider GET.
The bounded body uses the same interruptible wait as the response
headers. Scan cancellation discards partial bytes before cache insertion.
Both waits retain their separate phase timers. Local fixture reads use
the SDK's direct range read. If a file shrinks after opening, that read
returns an error without entering the SDK's file stream loop.

## One handle per scoped scan under the statement scope (2026-12-05)

The statement scope of [spec 23](../23-reader-reuse.md) §4 now reaches
bound and scoped reads. Under `lakehouse.reuse_scope = statement` a bound
scan acquires one storage handle when it is prepared, and every object it opens
from the manifest list on (manifest list, manifests, delete files, deletion
vectors and data files) is read through a clone of that handle: one
object-store client and one `scope_id` for those opens. With the setting off nothing
changes: every object opens a handle of its own, as before. There is no new
GUC.

The observation that admits the scan is not part of the scan. It still loads
the catalog pointer and reads the metadata object through a handle of its
own. A scan of N data files with M manifests and D delete files therefore
opens 2 + M + D + N handles with the setting off. With it on the first scan
opens two handles and a scan reusing the data handle opens just the metadata
handle.

The scan takes the setting when it is prepared, never when a file opens. Its
files open later, and a published reader opens them outside any executor
statement and possibly on another thread, where the setting cannot be read.
While a statement is running the scan follows the setting as that statement
started (R2: the statement running now decides, the one the host took up
last); while none is, a published
reader or anything between the fetches of a cursor, it follows the setting as
it is then and shares within itself only. A paused cursor's scope is never
asked, so a scan prepared under it takes no decision from the cursor and
leaves nothing in its scope. The decision travels with the prepared plan as
its `ReadAuthority`.

What stays per open, whichever handle serves it:

- the root-scoping check: an object outside the approved table root is
  refused before the handle is used, with `42501` as before;
- the admission check and the token: the scan's handle carries no interrupt.
  Each open is checked against the root's interrupt and then attaches its
  own `ReadInterrupt` or `ReadCancellation` to its own clone, so one open's
  token never reaches another open of the same scan, and a cancelled read
  leaves a sibling read of the same scan alone;
- the length probe: every file open still sends its HEAD, unless the
  manifest-length open is on (spec 23 §5);
- the read window, coalescing and parallel-range settings, which each open
  sets on its own clone.

The handle carries the root's request meter, so the meter still sees every
request.

**Statement reuse for bound scans (2026-12-12).** The first admitted
S3 scan obtains the data handle. A later scan in the running statement can
clone it only for the same UUID, exact snapshot, approved root and complete
connection identity ([spec 23 §4](../23-reader-reuse.md)). The manifest list
must pass the root check even on a hit. Metered scans remain private so that
their request attribution is unchanged. At the statement capacity a new
identity gets its own handle. Later statements start fresh (R2).

A previously unseen range still goes to the provider (R1). Reuse can save
client construction and repeated reads of resident ranges. Eviction, an
uncached read, a length probe or a different range can still cause another
request. The scoped-read fixture compares one scan with a self-join under
both settings.

The [historical q35 receipt](fixtures/bound-statement-handle.json) compares
builds `37d80308cc0` and `301b6b1a2af`. With SF10 and X0 the bound plan
scanned catalog_sales and date_dim twice each. Its logical range requests
fell from 496 to 253 on both the LAN and dataserver3. Metadata still had a
separate admission per scan. These counts describe those builds and cache
conditions. They are neither a wire trace nor a guarantee for every plan.

A file the same scan reads again, after a rescan or a rewind, with file opens
one at a time, is served from the block cache, as from any handle that read
it before: with the setting on the later pass sends the length probe only,
one request per file instead of five (the probe, two footer ranges and two
data ranges). A look-ahead wave reads its footers through the handle and
never caches them, and a rewind drops the footers it kept, so its files ask
for the probe and both footer ranges again on the later pass.

The evidence is the Rust tests of `read_task_tests.rs`, `read_binding.rs`
and `read_root.rs`:
the signed loopback provider, which records every request, and the
thread-local count of remote handles a test thread opens. For the test table
(two data files, two manifests, one equality-delete file) a bound scan opens
7 handles with the setting off and 2 with it on; for a four-file table read
in a footer-lookahead wave, 9 and 2; the request records are identical, the
rows are the same, the wave reuses its footers as before, and the length
probe and both footer ranges of a second file reach the provider through the
shared handle. The same tests pin that a token on one open does not cancel a
sibling open, that the meter sees every request through the shared handle,
that the setting is taken at preparation and not at a file open, and that a
scan prepared while a paused cursor's scope is on top follows the setting
and shares within itself only; that a cursor fetched for the first time from
inside a later statement keeps the decision of its own start; that the route
a sharing scan's plan takes, `ReadAuthority::Scan`, keeps the per-open checks
(an object outside the root is refused and a raised interrupt stops an in-root
open, neither opening a handle) and that `prepare()` inside a sharing
statement honors the root's interrupt probe before any file is requested;
and that a file read again by the same scan costs its length probe only, and
five requests with the setting off. The
managed cut reads its manifest list and manifest through the same handle (3
handles off, 2 on). Evidence class: emulator or fixture. What this is not:
the loopback origin is plain HTTP, so no local fixture demonstrates a
handshake or a latency saving. That needs a TLS endpoint and a client-side
connection count and remains a provider receipt to take.

## Superseded

2026-12-13 · R1 previously required a provider fetch for every range
unseen by the scoped handle. The proposed instance policy replaces that
fetch only for covered bytes after independent validation. Keep the old
rule until qualification and for all ineligible reads.

- 2026-12-12. R1's paragraph said that two bound scans never share a handle,
  and that one handle could remove only re-reads by the same scan, so a single
  pass left the request counts unchanged; the handle count gave 2 handles per
  bound scan with the setting on. With a handle per scan, a statement that
  scanned one bound table twice read its files twice (the historical q35
  receipt above: 496 logical range requests before, 253 after). #302 lets a
  later admitted S3 scan in the same running statement clone the first scan's
  data handle for the same table UUID, snapshot, approved root and connection,
  so a scan that reuses it opens only its metadata handle and reads resident
  ranges through the clone without a request. Each scan still makes its own
  metadata admission, and a range not yet read through the handle still
  reaches the provider. See “Statement reuse for bound scans” above and
  [spec 23 §4](../23-reader-reuse.md).
- 2026-12-12. A closed remote handle previously left its entries in the
  block cache until capacity eviction. A new handle cannot reuse that
  identity, so those bytes displaced useful entries. Each participating
  cache now releases the scope at the last clone's drop. Local root
  entries keep their existing lifetime. See [spec 15 §6.2](../15-staged-writes-and-caching.md#62-layer-1-immutable-bytes-block-cache-the-big-win-and-the-safe-one).
- 2026-12-12. Bound reads formerly rejected a dropped field before reading
  manifests because the selected schema could no longer resolve an equality
  key. Looking up manifest keys in historical schemas allows these reads
  while keeping dropped fields outside the selected schema.

- 2026-11-30. The stable-schema pilot refused every observation with multiple schemas. The explicit FDW pin profile now admits compatible rename and reorder history with Parquet footer validation, including on delete-free COUNT.
