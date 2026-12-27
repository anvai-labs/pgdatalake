# Durable send admission and scoped publisher transport

Extension 1.8 is opt-in. It consumes captured source binding records from
[1.7](03b-managed-capture-binding.md), the durable one-attempt protocol from
[04a](04a-publisher-recovery.md), and the [catalog and storage scope](01-catalog-storage.md).
The default install remains 1.6. The native production scheduler stays gated.

| Operation | Owner and durable result |
|---|---|
| `grant_publication_send(binding, catalog_prefix, s3_region)` and `revoke_publication_send(binding)` | The enrollment operator allows one capture binding generation to submit. The grant records the approved explicit prefix and object region. It keeps a revocation tombstone. A new grant requires a new capture binding. An empty prefix is explicit. A missing prefix is invalid. |
| `claim_managed_publication(operation, segment_ids)` | The SQL ledger derives schema/spec, relation incarnation and scope from the one binding shared by all immutable input members. Stamp the first claim in its original INSERT. Missing, mixed-generation and unstamped inputs fail as a unit. |
| `get_publication_send_binding(operation, owner_generation)` | The worker obtains the descriptor for one unresolved owner generation before provider access. The descriptor separates mutable claim ownership from the immutable capture binding and its generation. An inactive capture binding, absent grant, or altered members fail closed. |
| Standalone `CALL authorize_publication_send(...)` | The ledger revalidates the member set, capture state and grant in the same transaction that records the exact request. Scope and grant locks protect the decision until the locally WAL-flushed commit. This is the one-send boundary. A revocation committed before it stops authorization. A later revocation stops new sends and preserves the original intent. |
| `get_publication_lookup_binding(operation)` | Read-only reconciliation uses the exact binding stamped on the retained attempt and ignores the later send-grant state. Prior unstamped attempts remain reserved and available for existing reconciliation with independent original-scope evidence. The migration cannot infer that evidence. |

Transport consumes the descriptor returned by SQL. It binds the catalog
endpoint/prefix/namespace/table, expected authority UUID, approved Iceberg UUID,
ref, schema/spec, storage origin, region and exact root. It requires separate
compatible credentials and uses a single pinned load before storage I/O.
Validate the inline metadata and snapshot identity before assembling files.
Restrict reads and immutable writes to the approved root. Reject endpoint
overrides, redirects and changed identities. Reserve the original request after
an ambiguous reply and reconcile it with read-only provenance checks.

Test adapters use locally known fixture credentials. A deployed resolver needs
to obtain least-privilege current credentials through a trusted reference for
the exact enrolled scope, with expiry and rotation semantics. The scheduler
must manage stable ownership and retry policy while keeping operations durable
across process restart. HA and compatible managed reads retain distinct gates.

## Independent and joined acceptance

- The PostgreSQL provider demonstrates the original 1.7 mixed-generation claim,
  then rejects it in 1.8, checks ACLs and rollback, proves revocation wins before
  a blocked send, and proves an authorized attempt retains its original lookup
  descriptor after revocation. Check prior 1.6/1.7 attempts and no new send for
  an unstamped claim.
- The Rust transport provider independently refuses wrong binding, metadata
  scope and redirected requests. Check denied requests before storage work and
  exact submitted bytes against immutable preparation.
- The joined fixture captures ordinary `INSERT`, claims its exact member,
  sends once, and restarts PostgreSQL after remote acceptance. The worker input
  carries the database and operation identity. SQL supplies all route and scope
  fields. Use one crash-after-acceptance case and one returned HTTP 504 with
  grant revocation after acceptance. Require verification on the same original
  authority, WAL intent/body match, exact rows `[10]` and `[10,20]` from Trino,
  no replay POST, and a later segment retained for its own admission. Require
  zero remote calls when trying to claim against the revoked grant.

## Native worker integration

At public #70 the [Rust driver](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/publication_worker.rs) implements `drive_publication` over `PublicationLedger` and `PublicationCatalog`. The [joined test adapter](../../../src/backend/access/lakehouse/core/pgdatalake-core/examples/bound_publication_fixture.rs) shells out to psql and supplies fixture credentials. The [native publisher](../../../src/backend/access/lakehouse/publisher.c) excludes bound segments from its legacy path. Native dispatch and a runtime credential resolver were proposed work at #70. *(Corrected 2026-12-22: native dispatch has landed, and a first credential resolver with it. [Native one-shot dispatch](#native-one-shot-dispatch) runs an acquired operation in a one-shot worker, and it reads the credential from the operator-owned user mapping that a grant names: a static mapping, or a `lakehouse_publication_credentials` mapping for session credentials. Each subsection below records the gates of its own extension stage; [Native one-shot dispatch](#native-one-shot-dispatch) and the session-credential adapter after it say what has landed since. The production scheduler, and provider issuance, renewal, expiry and revocation of credentials, stay gated.)*

| Parallel owner | Input and result | First failing test |
|---|---|---|
| Ledger and scheduler (03/04) | Schedule by database and operation ID. Load claim and intent together, acquire by generation and reload before preparing. Drive the existing transitions on short SQL transactions. Keep source members, identity, ownership, attempt and receipt in PostgreSQL. | Stop the first owner after its intent commits. A second owner must reload the same attempt, retain its original members and perform lookup only. A late ordinary INSERT remains separately pending. |
| Credential resolution and transport (01) | Resolve the approved descriptor for the operation and purpose. Preparation and first submission use the current send binding. Recovery obtains read authority for the retained lookup binding. Return compatible catalog and object credentials with their scope and validity, or an explicit refusal. Challenge a new owner with a valid credential for a different binding. | A missing, mismatched, expired or unrepresentable credential blocks the corresponding I/O. A revoked send grant can still reconcile under separately authorized read access to the original scope. When that access is unavailable, keep the intent pending and back off. |
| Runtime adapter and qualification (04/08) | Feed the two adapters into the existing driver. Preserve its distinction between an unsent preparation failure, unconfirmed authorization, and a reserved attempt awaiting acceptance. Count catalog commit POSTs independently of the worker; report preparation PUTs and lookup GETs separately. | Trigger both barriers below using the same binary and ordinary bound INSERT path. Reuse the receipt consumer only after the native path passes. |

### Native retained-intent preflight

Opt-in extension 1.11 adds `lakehouse.preflight_managed_publication_lookup(operation, owner_generation)`. It launches a separately named, one-shot background worker in the current database under the approved effective non-superuser role. The role needs explicit launch and ledger read grants. The worker opens a short read-only SPI transaction and compares the typed operation, generation, immutable retained request and body digest. Its receipt reports a local preflight decision. The default extension install, legacy worker activation and provider dispatch retain their existing release gates.

A stale generation or an unsent job cannot qualify. A missing or damaged retained proposal and an ACL refusal surface as typed local outcomes. Cancellation of the requesting backend cannot leave an active publication duty. Native preflight neither acquires ownership nor consumes staged row payloads. The 1.12 recovery stage below consumes the retained decision. The 1.11 preflight remains available for independent local diagnosis. [Native fixture](../../../src/test/lakehouse/fixtures/native-managed-lookup-check.py)

### Native retained-intent reconciliation

Opt-in 1.12 exposes `lakehouse.reconcile_managed_publication_lookup(operation, owner_generation)`. A trusted internal non-superuser has the minimum ledger transition grants for this worker. Give application and general reader roles neither the launcher nor the direct generation and finalize permissions. The operator approves a separate lookup mapping in `lakehouse.publication_lookup_grants` keyed by binding and worker role, with an exact PostgreSQL mapping OID and expiry. The operator owns the credential server. The worker gets no server ownership or `USAGE`, and its credential mapping must be role-specific. The mapping carries a scoped catalog bearer and static S3 key pair in this profile. The current binding and grant are read under SPI. Secrets stay in worker memory and outside the cross-process receipt.

The worker checks the expected generation and retained body, copies the typed request into operation-owned memory, and commits the generation claim. It calls the Rust lookup-only ABI outside SPI and outside a PostgreSQL transaction. The current caps are 16 KiB for the descriptor, 64 KiB for the retained request, and 1 MiB and four seconds for the manifest proof. The underlying scoped REST timeout still applies. A provider acceptance matching the exact retained pin and digests can finalize only under the claimed generation in another short transaction. Missing, contradictory or unavailable proof leaves the original intent held. If a caller loses its reply it rereads the ledger before another lookup. Native recovery has no provider append path.

CI exercises a lost catalog reply and a lost PostgreSQL authorization acknowledgement through native 1.12 after immediate restart. It moves the owner generation while an exact provider reply is in flight and expects `40001` at finalization with no published flip. A fresh native lookup can finish the same intent. The real joined cut also exercises missing, expired and stale approvals. Native scheduling, shorter-lived provider session tokens and native send activation have separate gates. [Mixed-cut fixture](../../../src/test/lakehouse/fixtures/managed-cut-check.py) · [Restart fixture](../../../src/test/lakehouse/fixtures/bound-publication-restart.py)

### Native send authorization hold

Opt-in 1.13 adds `lakehouse.hold_managed_publication_send` for a trusted internal
role and one bounded prepared proposal. The function launches a one-shot
worker on the current active primary. The worker runs the existing
`authorize_publication_send` procedure through a top-level PostgreSQL portal.
That procedure locks and rechecks the approved send binding, reads the exact
membership and persists the prepared request and its digests. Its synchronous
local commit precedes the returned intent XID. The launcher transfers at most
64 KiB of prepared bytes and carries no provider credentials in shared memory.

The launcher command must run standalone on an active primary with no assigned
transaction ID. It returns `55000` before starting a worker if the surrounding
command assigned an XID, which can happen in autocommit SQL. A monotonic
10-second launcher deadline applies even with `statement_timeout` disabled.
On cancellation or deadline expiry, the launcher requests worker termination
and returns `57014`. Resolve an uncertain outcome by lookup. The procedure can
already have committed when a receipt is lost.

The worker stops after the transaction and reports the held intent as
lookup-only. Keep it in a controlled operator context. Holding an unsent intent
reserves the operation and requires later lookup or operator reconciliation.
The hold receipt supplies no dispatch capability, and the worker makes no
provider request. The default extension and scheduler retain their existing
activation gates.

CI races two native hold requests and requires a single authorization. The
lost-acknowledgement test pauses the worker after the actual WAL-flushed
authorization, cancels the launcher and restarts PostgreSQL immediately.
Reopening the ledger must find the original proposal, membership and commit
record, preserve the later segment and discover the held operation for lookup.
A repeated attempt cannot authorize another send. Tying this barrier to a
one-use prepared provider submit capability, independently issued credentials
and native polling has a separate gate. [Native barrier fixture](../../../src/test/lakehouse/fixtures/native-managed-send-hold-check.py)

### Scoped native send preparation

`prepare_publication_send` is the Rust boundary for a future native dispatcher.
*(Corrected 2026-12-22: the native dispatcher has landed and calls this
boundary; see [Native one-shot dispatch](#native-one-shot-dispatch).)*
Load the exact acquired job and bounded member payloads from PostgreSQL and
release the ledger transaction before calling it. The send observation names
the acquired operation, binding and owner generation. Compare it to the job
before provider work. The scoped transport compares the immutable binding and
table UUID to its independently admitted `Send` credential bundle. Refuse a
reserved or complete job, expired lease, misordered or changed member payloads
and a batch above its byte, row or member budget.

The owned `PreparedManagedSend` keeps the original catalog client and route in
the current process. Its shared request view exposes the exact bounded body,
digest, parent and proposed snapshot for the eventual standalone authorization.
The handle has no public submit method. Dropping it or observing cancellation
before or after preparation sends zero catalog commit POSTs. An in-flight
request may finish before cancellation is observed. Immutable prepared objects
can remain unreferenced after cancellation or a stale authorization; their
retention and cleanup follow the existing writer object policy.

The existing Rust driver still consumes its prepared request only after the
ledger confirms the exact committed authorization. A future native dispatcher
must recheck the current grant and generation at that same transaction boundary
and consume the original in-memory request in the same process. Treat serialized
bytes, the hold receipt and a restarted worker as lookup-only. The native C
executor and its two reply-loss drills have separate gates.
*(Corrected 2026-12-22: this paragraph's "future native dispatcher" and its
C executor have landed, and CI runs both reply-loss drills in
`native-managed-dispatch-check.py`. The recheck it requires stands.)*

The provider test drops a prepared handle after the transport is released and
separately cancels during the third create-only PUT. Each case observes one
catalog GET, one manifest GET, three object PUTs and zero catalog POSTs. The
parent remains pinned at snapshot 100. Stale generation, wrong scope or purpose,
expired credentials, changed members, oversize and initial cancellation observe
zero requests. [Scoped transport tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/publication_transport/tests.rs)

### Process-local native preparation ABI

The generated C header exposes `pg_datalake_prepare_managed_send` and
`pg_datalake_drop_managed_send`. The native caller supplies committed copies
of one acquired unsent job, its source column layout and its ordered members.
The request JSON carries `target`, `operation_id`, `owner_generation`,
`input_digest` as 64 hex characters, and the independently observed
`observation` with mode, operation, binding and owner generation. The
credential adapter separately supplies the approved send target, expiry and
catalog and object credentials, including an optional SigV4 session token.
The Rust transport compares the two targets before provider I/O. The native
caller owns role-specific credential enrollment and purpose checks.

Each descriptor is limited to 16 KiB and the schema to 64 KiB. Credentials
are length-delimited UTF-8 fields of at most 4 KiB each. A preparation
accepts at most 1,024 members, 65,536 rows and 8 MiB of capture payload; a
job that names its ledger, which the proposal stamps, at most 256 members
([A lost tail on a bound table](#a-lost-tail-on-a-bound-table), stage 2).
The member payloads use the existing UTF-8 JSON capture format. A refused
preparation clears the result view and returns no owner. A preparation
that adopts
([A lost tail on a bound table](#a-lost-tail-on-a-bound-table), stage 3)
does the same and sets `adopted`, with the carrier's snapshot, the count
in `adopted_len` and those members' ids in `adopted_segments`, an array of
256 that a constant assertion ties to the library's stamped-member cap; the
native caller records the adoption with the ledger before it reports one.
The worker library's failure for the same preparation, `CarrierAdopted`,
also carries the generation the call acquired the claim at, which the
ledger is given for its adoption.
On success, the
view borrows the exact request bytes and exposes the parent, proposed
snapshot and SHA-256 digest. Copy what authorization needs while the
owner lives. Drop consumes the owner in the preparing process and clears
its pointer slot. SQL, DSM and WAL never carry the handle or credentials.

The caller closes its PostgreSQL transaction before preparation and checks
for cancellation after Rust returns. An in-flight immutable object write
can complete during cancellation. Preparation and discard send no commit POSTs.
The scoped provider fixture exercises this boundary with one catalog GET,
one manifest GET, three create-only PUTs and zero commit POSTs. Parent 100
stays current. The same test requires zero provider calls for wrong
credential scope, stale ownership, expired credentials and excess members.
This qualifies the preparation and lifetime boundary. One-shot native
authorization and dispatch still require the two reply-loss drills below.
*(Corrected 2026-12-22: both drills now run in CI, in
`native-managed-dispatch-check.py`.)*

### Native prepare-only diagnostic

Opt-in extension 1.14 adds `lakehouse.prepare_managed_publication_send` for a
trusted operator worker. Request an acquired operation and generation on an
active primary from a standalone read-write command with no assigned XID.
The one-shot PostgreSQL worker loads the exact source layout, ordered
captured members and current binding under short ledger locks. The operator
approves a Send-purpose mapping by binding and role in
`lakehouse.publication_native_send_grants`. This separate record supplies the
exact approved target, mapping OID and expiry. Keep the server and credentials
operator-owned and give the worker neither server USAGE nor direct ledger
mutation privileges. The bounded loader lets this trusted role read its own
scoped source members. Rotate with a newly approved mapping. The initial
mapping adapter supplies a catalog bearer and static S3 keys. Hosted issuer
rotation and temporary session credentials have separate gates.

The worker copies bounded data into its own memory and commits the load
transaction before provider preparation. It drops the Rust owner before
processing pending PostgreSQL cancellation, then reports the parent,
candidate snapshot and request byte count with status
`prepared_discarded`. A launcher deadline of 20 seconds requests worker
termination. A provider operation in progress can finish before the worker
observes termination. A stale or unavailable prerequisite rolls back the
load and returns SQLSTATE without transmitting provider diagnostics.
An Iceberg table property that the writer cannot follow is the exception:
the error names its key, never its value.
The receipt carries no credentials, exact proposal body or handle. The
diagnostic creates no WAL send intent and changes no catalog reference.

CI runs the one-shot worker over ordinary captured INSERT with Lakekeeper,
S3-compatible storage and a Trino pin oracle. It checks wrong role, missing
or expired approvals, wrong target and stale generation before catalog I/O.
It also cancels a worker during catalog preparation and forces catalog
unavailability. The claim, generation and staged duplicates stay unchanged
on every path. The
catalog must see zero commit POSTs. Immutable prepared objects may remain
unreferenced until normal cleanup. Use this diagnostic with a disposable or
explicitly approved test target. The default extension and publication
scheduler retain their existing activation gates.

### Native one-shot dispatch

Opt-in extension 1.16 adds `lakehouse.dispatch_managed_publication_send`
for an acquired operation and owner generation. A trusted internal
non-superuser needs the existing send authorization procedure and ledger
transition privileges, the metadata-only scope loader, and the explicitly
granted launcher. Keep the role separate from application and reader
logins. The 1.14 preparation diagnostic retains its narrower grants. The
initial adapter uses the same operator-owned static Send mapping as 1.14.

The worker loads exact captured members, closes its PostgreSQL transaction
and prepares one process-local Rust proposal. It then opens a short
transaction to recheck the generation, current Send approval, exact mapping,
source layout and approved scope. It holds the approval, mapping, foreign
server, binding and claim locks until the authorization commits. The second
load reads metadata and checks member digests under the existing ledger
fence. The original payload bytes stay in the preparing worker.

The same worker runs the top-level authorization portal with the exact
parent, proposed snapshot, input digest, proposal digest and raw body.
A synchronous-local PostgreSQL commit establishes the durable intent. The
portal returns a verified transaction ID before any POST. The worker
consumes its sole Rust owner outside PostgreSQL transaction and SPI state.
The internal ABI compares the exact committed fields to the owned proposal
and clears the owner before calling the provider once. PostgreSQL errors
and cancellation are checked outside Rust. Recovered state and SQL
receipts have lookup authority only.

An acknowledged response and an unknown catalog outcome both require
separately admitted read-only verification before finalization. A lost
PostgreSQL acknowledgement leaves a reserved intent with zero POSTs. An
expired Send credential may decline the attempt after the durable intent.
The durable authorization commit is the boundary for ledger revocation.
Revocation committed first makes the worker refuse authorization. A
revocation committed after authorization leaves the original reservation
for fresh Lookup reconciliation, even if the live worker has yet to send.
A database approval change cannot recall that send. An immediate-disable
contract needs independent network or provider-credential fencing. Repeat
dispatch refuses retained operations before provider I/O.

The [native fixture](../../../src/test/lakehouse/fixtures/native-managed-dispatch-check.py)
forces cancellation before authorization, expiry and owner takeover during
preparation, authorization reply loss and catalog acceptance reply loss. Its proxy
compares the actual POST to the original WAL-flushed body before forwarding
it. The fixture repeats the exact read-only lookup after physical PostgreSQL
restart and keeps the later captured segment pending. This qualifies the
one-shot static fixture path. Scheduled polling, temporary hosted
credentials, promoted-primary failover and managed overlay visibility
have separate gates.

### Native session-credential adapter

Opt-in extension 1.17 adds the `lakehouse_publication_credentials`
foreign-data wrapper for operator-owned credential servers. It has no data
handler. The role-specific user mapping holds `purpose` (`send` or `lookup`),
`token` (catalog bearer), `s3_access_key` and `s3_secret_key`, and an optional
`s3_session_token`. Each credential value is bounded at 4 KiB. Options
belong on the user mapping. Ordinary FDW mappings retain their original
validator and static reader options.

The existing Send and Lookup grants bind separate roles and exact mapping
OIDs to the intended table binding. The native adapter requires the
mapping's declared purpose to agree with the worker's purpose. Keep the
server operator-owned, with no ownership or server USAGE for the worker.
The grant expiry must be no later than either credential's expiry. Both
workers use length-delimited credential material and the existing scoped
SigV4 provider. Send rechecks the full material, including the session
token, under the durable authorization locks. Rotation after preparation
and before authorization discards the proposal without a POST. Reconcile
a reserved attempt with a fresh, separately approved Lookup mapping.

The native fixture preserves the existing static-mapping cases and
repeats catalog reply loss with independent synthetic session tokens.
A loopback recorder requires the exact signed session header and enrolled
prefix for each purpose, and SeaweedFS verifies the forwarded signature
and object operation. A missing token yields a 403 before any intent or
catalog POST. Wrong-purpose approvals yield zero origin calls. Rotation
between preparation and authorization leaves only unreferenced immutable
objects. A valid Send and independent Lookup recover one accepted POST
and the same exact rows after PostgreSQL restart. This qualifies native
session-token transport and fencing in the fixture. Provider issuance,
real cloud expiry and revocation, credential renewal and hosted policy
qualification have separate gates.

### Discovery and dispatch

Extension 1.9 adds two read-only keyset pages. Both accept a page size of 1 to 1,024. Start with a NULL cursor, advance using the last row even if held and wrap after an empty page. The page reports candidates from one database snapshot. Owners must still use the transactional claim, compare-and-advance and WAL authorization operations after a page is read.

| SQL boundary | Consumer and next action |
|---|---|
| `discover_managed_publication_segments(after_segment, page_size)` | Read segment ID, binding ID, captured row count, payload bytes and eligibility. Group eligible rows under one binding within the worker's byte, row and member limits. An active target reservation or revoked grant holds the work. Claim those exact members transactionally before reading payloads or preparing files. |
| `discover_managed_publication_claims(after_operation, page_size)` | Read operation ID, owner generation, binding ID and `send`, `lookup` or `hold`. New sends still require a current grant. A retained attempt uses lookup even after send-grant revocation or source relation removal. A held operation advances the scan cursor and stays reserved. Reload by operation and verify ownership at dispatch. |

The discovery indexes restrict pages to pending or unresolved managed work. Both interfaces require explicit operator/worker access. A native scheduler consumes these pages, owns poll cadence and fairness, and obtains credential approval from operator state. The deployment issuer integrates through the credential handoff below. The joined test exercises the sequence in the disposable adapter. The default extension version and native background-worker activation retain their existing gates.

### Bounded ledger adapter

Opt-in extension 1.10 supplies the two read boundaries a native worker needs after discovery. `load_managed_publication_job(operation)` obtains the immutable binding and operation, current owner generation, original digest and retained intent in one PostgreSQL snapshot. Reconciliation can load that job after send-grant revocation and source removal. It uses the retained proposal and never needs to read staged payloads.

For new work, `load_managed_publication_members(operation, owner_generation, max_rows, max_bytes)` checks the existing send grant, generation and exact membership under the ledger locks. It measures logical payload length before returning bytes, including TOASTed values. Invalid budgets return `22023`, a stale owner returns `40001`, and a budget refusal returns `54000`. The worker opens no provider connection for a refused load. It keeps the statement transaction short and uses the separate WAL authorization call before any catalog commit.

The SQL-backed worker fixture uses both typed functions and passes a `PublicationDispatchHint` from discovery into either `dispatch_publication_send` or `dispatch_publication_lookup`. The hint carries the operation UUID, binding UUID, owner generation and discovered mode. Hold and wrong-purpose hints do not load a job. The dispatcher checks the fresh job before ownership acquisition. A send wake that observes a retained intent before or during acquisition returns to discovery. A lookup wake receives only a read capability, reloads the same retained attempt under the acquired owner and can finalize only on matched acceptance. `None` requests rediscovery without remote work. Ledger and timeout errors retain their stage and must be isolated so one binding cannot block a poll page.

The native background-worker adapter owns the SPI transactions, cancellation and provider issuer integration. End the discovery transaction before remote calls. Preserve separate committed authorization and finalization boundaries and use current purpose-specific credentials. Reuse the same dispatch functions, exact-pin oracle and fault barriers. [Ledger smoke](../../../src/test/lakehouse/fixtures/publication-ledger-load-check.py) · [Discovery and cut smoke](../../../src/test/lakehouse/fixtures/managed-cut-check.py)

### Credential handoff

The native worker selects the purpose before consulting an operator-approved resolver. For a new send resolve against `get_publication_send_binding`. For lookup resolve against `get_publication_lookup_binding` and the retained operation. The resolver matches the SQL request against an independent approved grant indexed by binding and purpose before invoking the issuer. The issuer receives opaque catalog and object credential references. The resolver's trusted enrollment supplies the target descriptor and explicit purpose together with a catalog bearer and S3 signing material. Return the earliest credential or grant expiry. The Rust [transport](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/publication_transport.rs) requires an exact descriptor and purpose match and checks expiry at construction and when obtaining request credentials. The descriptor includes the binding generation, relation incarnation, catalog route, table UUID, ref and S3 origin and root. It carries an optional S3 session token through SigV4 signing. Provider and operator adapters own credential issuance, policy and revocation.

A send transport can prepare and produce a one-use proposal. A lookup transport can verify a retained proposal. The scheduler obtains a fresh lookup bundle even after a successful send. Refresh can change credentials for the same target and purpose. Persist the descriptor and attempt in PostgreSQL. Keep credentials in memory and out of retained bytes and receipts. If credentials expire after the local authorization but before submission, preserve the intent for lookup-only recovery. A replacement bundle can authorize lookup on the original binding. It cannot reissue a send for the reserved intent.

Provider tests check wrong target, wrong purpose and expiry before I/O, and confirm that catalog and object requests use purpose-specific credentials and that SigV4 carries the session token. The PostgreSQL/Lakekeeper/SeaweedFS fixture verifies both reply-loss barriers with a separate catalog bearer and read-only object identity for recovery. The real cloud issuer, role or prefix policy, refresh, and scheduled native integration each require their own evidence.

**Two different reply-loss barriers.** Begin at a retained parent with `[10]`, commit a bound INSERT of 20, and capture a later INSERT of 30 separately. Record the actual UUID, parent pin, operation, member IDs and intent commit record in both runs.

1. **PostgreSQL authorization reply lost.** Hold the caller after the standalone authorization commits locally and suppress its success response before dispatch. Expect one WAL-flushed intent and **zero catalog commit POSTs**. Restart, allow read-only lookup, and observe the unchanged parent and original reservation. Missing acceptance evidence leaves the claim pending. A timeout, credential refresh or generation advance cannot free its members for another append.
2. **Catalog acceptance reply lost.** Let the originally authorized POST reach the catalog, suppress its reply, and restart. Expect one WAL-flushed intent and **one catalog commit POST in total**, including recovery. With fresh original-scope evidence, finalize exactly the first member. Trino sees `[10]` at the parent and `[10,20]` at the accepted pin. The later member remains pending. A stale or unavailable lookup leaves the intent reserved.

The [joined fixture](../../../src/test/lakehouse/fixtures/bound-publication-restart.py) now covers both barriers with its test adapter. In the first case a procedure in the disposable database calls the original authorization procedure and terminates its own backend after the nested COMMIT. The caller loses the PostgreSQL connection before the outer CALL can acknowledge success. Qualification independently reads the source and intent WAL commit records, compares the retained request bytes before and after immediate restart, and checks the current catalog head and Trino rows. Preparation may already have created files. The zero count measures catalog commit POSTs.

**2026-12-21. Publication verification.** The claim and restart fixtures
read the snapshot set directly from Iceberg REST table metadata (§8.5 of
[RULES](../RULES.md)). Capture the actual starting set, including any
snapshot created for an empty table. Reuse its route and table UUID. After
each publication or recovery barrier, reload the table outside the fault
proxy and check the UUID, exact head and complete set of integer snapshot
IDs. Reject a failed reload or duplicate IDs. An earlier metadata response
must never stand in for a new observation. Keep Trino's independent row
reads at the old and proposed pins, and its legacy append read. This
changes the verification client only. Worker requests, fault boundaries
and ledger assertions are unchanged.


A scheduler with a lookup-only wake calls `reconcile_publication(ledger, operation, lookup)`. Its lookup callback receives the original claim and retained request. An unsent operation returns `None` without ownership acquisition or remote I/O. A completed operation returns its local receipt. A reserved operation takes a generation, rechecks the same immutable attempt, and can finalize only on matching acceptance. Only a separately admitted send job uses `drive_publication` to prepare. Both entry points reject an observed reservation that changes or disappears during ownership transfer. Real credential resolution and the native scheduler must reproduce both fault barriers before their receipts can enable the managed overlay. Publisher wake cadence, promoted-primary recovery and external visibility deadlines keep their own gates.

### A lost tail on a bound table

The two barriers above cover a crash on the same server, and a bound send
is safe against one. The POST follows the authorization commit, and that
commit is synchronous-local, so a crash on the same server sends nothing
twice: before the commit nothing has been sent, and after it a retained
attempt keeps the operation lookup-only. A lost tail is different. An
archive restore, the promotion of a standby that had not received the last
WAL, or the restore a lost volume forces returns the ledger to an earlier
point while S1 keeps what the lost stretch committed.

A bound send writes locally in this order:

| Step | What commits locally |
| --- | --- |
| L1 | The captured rows: sealed segments, in the insert's own transaction |
| L2 | The claim: `publication_claims` and its `publication_members` |
| L3 | The attempt and the authorization: the retained request and its digests |
| — | The catalog commit: a carrier |
| L4 | Finalization: the claim verifies and its members turn published |

Where a lost tail ends decides the rest. Installations at `0.1` behave as
the third column says; from `0.2`, stage 1 below, as the fourth; from `0.4`,
stage 3 below, as the fifth:

| The tail ends | The ledger afterwards | Outcome at `0.1` | Outcome from `0.2` | Outcome from `0.4` |
| --- | --- | --- | --- | --- |
| before L1 | The segments are gone with the tail and their ids are issued again | The carrier has no local evidence; the rows are sent again only if the application re-applies them | Every later send to the table is refused by name until the operator recovers it | A member the carrier lists with its own digest is adopted there; a claim of members the carrier does not list is sent, building on it, and rows the application re-applies under a new segment id go to the lake again |
| between L1 and L2 | The segments are present and unclaimed | A new claim sends them again: duplicate rows | A new claim of exactly the carrier's members is confirmed at the carrier with no send; any other claim is refused by name | A claim of exactly the carrier's members is confirmed there; a cut claim has the members the carrier holds adopted there and is released, and the remainder is claimed and sent beside it |
| between L2 and L3 | The claim is present and its attempt is not | The dispatcher sends the operation again: duplicate rows | The claim is confirmed at the carrier with no send | Unchanged |
| between L3 and L4 | The attempt is present | Lookup reconciliation finalizes it | Unchanged | Unchanged |

A bound carrier carries its operation id, `pgdatalake.input-sha256` (the
digest of its whole member list) and
`pgdatalake.manifest-list-sha256`, and no ledger and no segment. So at
`0.1` nothing in the first three cases tells the dispatcher that the
catalog already holds these rows. From `0.2` the input digest does when a
claim holds exactly the carrier's members, and otherwise the carrier is
refused; stages 2 and 3 judge a carrier member by member.

**Reads stop advancing in the same three cases** at `0.1`, and from
`0.2` wherever the carrier is left without an attempt: where the
dispatcher refuses the send, and from `0.4` where it adopts members at a
carrier or passes a carrier of this ledger over, since an adoption writes
no attempt. A claim confirmed at a carrier verifies there with an attempt
whose expected parent is the carrier's parent, so the managed read
certifies that pin as it certifies any other.
The managed read
certifies each pin against local rows: exactly one attempt whose claim
verified at that snapshot, whose expected parent is the pin before it and
whose members hash to the claim's input digest
(`get_managed_read_additions`). A carrier no claim confirmed has no
attempt, so the
chain breaks there and `select_compatible_pin` reads at the newest certified
pin below it. From then on every bound publish lands in the overlay only,
as [15 §4.3.2](../15-staged-writes-and-caching.md#432-legacy-segments-beside-bound-relations-the-two-remaining-gaps-201) says
of an uncertified carrier, until the overlay passes a limit: the managed
read's 16,384 visible segments, or the 65,536 rows and 8 MiB an executor may
load. Past either, a read fails with `54000`. Rows whose segments left with
the tail are in the remote table and absent from reads. The read anchor is
immutable, so the chain is not healed. Recovery is the operator's decision
[06i](06i-lake-compute-topology.md#writer-sequence) names: from `0.5`,
`lakehouse.reenrol_managed_capture` enrols a drained table again at the
lake's head (stage 4 as built).

**Proposed decision (2026-12-18).** Four stages, each landing on its own
and useful alone. All four have landed, as the upgrade scripts `0.2` to
`0.5` carry them. 06i's hold after a lost-tail recovery stands until the
operator has re-enrolled each affected table.

1. **Adopt or refuse.** Before an operation's first attempt, with the
   table metadata `prepare` has already loaded, the dispatcher walks
   `main`'s ancestry from the head. The walk stops at the first snapshot
   this ledger has verified in this lineage, or at the enrollment anchor,
   whichever it meets first; when it meets neither, it ends where the
   retained ancestry ends. Only a carrier the bound transport stamped is
   judged, because that is what a lost tail orphans. One whose
   `pgdatalake.input-sha256` equals the claim's input digest already holds
   exactly these members: the dispatcher records the proposal that carrier
   committed, as it records any proposal, and sends nothing; the lookup
   role confirms it against the catalog, and the pin becomes certified. Any
   other on the way refuses the send with a named error. A carrier the
   bound transport did not stamp is passed over, as the send builds on it
   today ([15 §4.3.2](../15-staged-writes-and-caching.md#432-legacy-segments-beside-bound-relations-the-two-remaining-gaps-201)).
   With one writer of bound carriers per table, 04a's prerequisite, no
   lost tail, and a lineage enrolled with its anchor at or above every
   earlier lineage's bound carriers, every bound carrier above the anchor
   is verified in this lineage and stops the walk, so the refusal cannot
   fire. A fixture must show that an ordinary send is never refused, that a
   carrier the transport did not stamp is passed over, and that a bound
   carrier this ledger cannot attribute is refused. This stage adds SQL and
   ships as the first `0.1` to `0.2` upgrade
   script.
   *(Superseded 2026-12-18, two sentences of the decision merged in #432.
   It read "the dispatcher finalizes against it with no POST, records the
   evidence the tail took, and the pin becomes certified", and "With one
   writer of bound carriers per table, 04a's prerequisite, every bound
   carrier on the way is this ledger's own, so the refusal cannot fire".
   Review of the first build (#437) found that finalizing on the
   dispatcher's word certified a pin with no catalog evidence: any role
   able to record the adoption could certify a snapshot the catalog does
   not hold. Confirmation therefore stays with the lookup role, as for a
   lost reply. The second sentence missed a lineage enrolled with no
   anchor on a table that already carries an earlier lineage's bound
   carriers; its first send is refused.)*
2. **Stamps.** A new bound carrier also carries
   `pgdatalake.send-ledger-id`, `pgdatalake.send-segment-ids` and
   `pgdatalake.send-segment-digests`: the ledger's identity, its members,
   and for each the first 8 bytes of SHA-256 over the claim's own
   `(seg_id, row_count, payload_digest)` triple. The keys are bound-specific:
   a bound carrier that carried `pgdatalake.ledger-id` would read as a
   legacy carrier to every older reader ([15 §4.3.2](../15-staged-writes-and-caching.md#432-legacy-segments-beside-bound-relations-the-two-remaining-gaps-201)).
   A carrier without the keys is never ours member by member.
3. **Adopt per member.** Each member is judged on its own, as the legacy
   rule 1 judges a segment. A claim has exact members, so a partly carried
   claim is released while it has no attempt, because nothing has escaped,
   and the remainder is claimed again. *(Landed at `0.4`; see "Stage 3 as
   built" below.)*
4. **Re-enrolment.** A member that a carrier of this ledger lists and the
   ledger no longer holds has no local row and cannot be certified, so
   reads stay below that carrier until the table is re-enrolled. The
   reader's contract stays: nothing heals a broken chain, and a pin is
   certified only against local rows. Re-enrolment is the audited re-anchor
   [15 §4.3.2](../15-staged-writes-and-caching.md#432-legacy-segments-beside-bound-relations-the-two-remaining-gaps-201) says must be designed first, and it needs its own design before
   any code. The enrollment rules as written refuse it:
   `enroll_managed_capture_with_anchor` requires an empty source ledger and
   sets an anchor only for a first generation, and a staged segment belongs
   to the binding that captured it, which it cannot change. So a procedure
   that re-enrols a table with its anchor at the current head must say how
   it carries staged rows that no carrier holds into the new generation;
   without that, those rows can no longer be published.
   *(Superseded 2026-12-19 in part: it landed at `0.5` with a different
   shape, because stage 3 lets the publisher drain the table, so the
   procedure requires no unpublished row instead of carrying rows; see
   "Stage 4 as built" below.)* It answers, in part,
   [03](03-managed-visibility.md)'s "Online re-anchoring remains
   a separate prerequisite" and the [15 §4.3.2](../15-staged-writes-and-caching.md#432-legacy-segments-beside-bound-relations-the-two-remaining-gaps-201)
   bullet "Recovery is not offered today, and this design does not invent
   it": a drained table is enrolled again under an exclusive lock, and an
   online re-anchor while a cut runs is still not offered.

**Stage 1 as built (2026-12-18).** The `0.1` to `0.2` upgrade script
carries it, and nothing in it contacts the catalog or grants a new
privilege.

- **The chain.** `lakehouse.load_managed_publication_chain(op)` returns
  the anchor of the claim's lineage and the 512 most recent snapshots that
  lineage verified on the table, ordered by their Iceberg sequence number
  on `main`; snapshot ids are random and give no order. The table
  `lakehouse.publication_verified_recency` holds one row per verified
  publication: its lineage, its snapshot, and the sequence number of the
  snapshot its retained proposal adds. A trigger writes it when
  `finalize_publication` verifies a claim, and the upgrade backfills it
  from the retained proposals of every claim verified before `0.2`. A
  proposal that names no sequence number ranks last, and a row counts only
  while its claim is still verified at that snapshot. The native job
  carries the chain, so both loads of one dispatch read the same one.
- **A carrier that holds the members.** `prepare` rebuilds the proposal
  that committed the carrier: the staged-append request with the carrier
  as its snapshot and the carrier's parent as the expected head. The
  dispatcher records it through `lakehouse.authorize_publication_send`,
  with that procedure's generation, send-binding, grant and fsync checks,
  and never submits it; the Rust owner refuses to. The native receipt is
  `carried`, with the intent's transaction id and the snapshot, and
  `lookup_only`; the prepare-only diagnostic reports `carried` with the
  snapshot and records nothing. The claim stays unverified until the
  lookup role confirms the proposal against the catalog and the carrier's
  manifest list, exactly as it confirms an attempt whose reply was lost.
  The lookup accepts a proposal whose `pgdatalake.operation-id` names
  another operation, which happens when the tail took the claim, because
  `pgdatalake.input-sha256` must still equal this claim's input digest.
- **A carrier this ledger cannot attribute.** The send is refused with
  SQLSTATE `55000`, "managed publication is not sent: snapshot N on main
  holds rows this ledger cannot attribute", and the claim stays unsent.
  From `0.3` the refusal also holds it (stage 2 as built, below).

The judgment sits where `prepare` has loaded the table and before it
writes an object, so a carried claim costs the dispatcher one metadata
read and no object write, and the lookup one metadata read and one
manifest-list read. A job from an installation below `0.2` carries no
chain and is not judged.

**Changed at `0.2` (2026-12-18).** A lineage enrolled without an anchor on
a table that already carries an earlier lineage's bound carriers sent its
first publication on top of them at `0.1`. From `0.2` the walk meets those
carriers, which nothing in this lineage verified and no anchor stops, and
refuses the send: they cannot be told apart from carriers a lost tail
orphaned. Enrol such a table with
`enroll_managed_capture_with_anchor` at the current head.
*(Superseded 2026-12-19 in part: from `0.4` the refusal stands for a
carrier that is not this ledger's stamped one; "Changed at `0.4`" below.)*

**Changed at `0.4` (2026-12-19).** The stamps let the walk tell a cut of
this ledger from a carrier it cannot attribute, so it no longer refuses
every stamped carrier it meets above the lineage's last verified snapshot
or anchor. A carrier of this ledger with well-formed stamps that holds
none of the claim's members is passed over, and the send lands above it.
A cut claim's remainder needs that (stage 3 as built). It also reaches two
lineages of one database on one remote table, which stamp with one
ledger: a lineage enrolled without an anchor on a table that carries an
earlier lineage's stamped carriers sends its first publication on top of
them, as it did at `0.1`, and a lineage that still publishes below a
later lineage's carriers keeps publishing above them. No member is sent
twice, because a carrier that holds none of the claim's members holds
none of them. Rows are not the measure: after a restore an application
that re-applies the same rows under a new segment id makes members the
carrier does not list, and they are sent again as new rows, as
[03](03-managed-visibility.md#a-ledger-rewound-under-its-identity-2026-12-17)
says of a reissued id. Nothing refuses or reports it. Once either lineage
publishes above the other's carrier, a lineage with an
anchor reads below it, on the overlay, until the
overlay passes a limit (the paragraph on reads, above). Two lineages
publishing to one remote table are two writers of its bound carriers.
Until [04a](04a-publisher-recovery.md)'s prerequisite holds, a ledger with
all send intents and single-writer fencing, the table keeps one writer by
the operator's discipline: every
other lineage drains its staged rows and stops publishing to it before a
new one is enrolled with its anchor at the current head. From `0.5`,
`lakehouse.reenrol_managed_capture` retires the old lineage itself (stage
4 as built). A
carrier without the stamps, with another ledger's, or with malformed
lists is refused as before.

`0.2` also revokes `lakehouse.start_publisher()` from `PUBLIC`, and the
function returns false while recovery is in progress, so a standby session
cannot register a worker that would start at promotion, before 06i's hold.

**Stage 2 as built (2026-12-18).** The `0.2` to `0.3` upgrade script
carries it.

- **The stamps.** The send job names the ledger
  (`lakehouse.ledger_identity()`, as text) for every claim of at most 256
  members, and `prepare` stamps the three keys of stage 2 onto every new
  proposal, from the members the dispatcher has already matched to the
  claim's input digest, so each stamp is bound to the claim. One Rust
  function serves the native dispatcher and the Rust worker. A carried
  proposal is the carrier's own and keeps whatever it was stamped with. A
  job that names no ledger is sent unstamped, as before: one from an
  installation below `0.3`, or one for a claim of more than 256 members.
- **256 members.** Both claim entry points share
  `lakehouse.claim_publication_inputs`, which takes 1 to 256 segments for a
  bound claim and 1 to 1,024 for an unbound one. 256 members at the widest
  ids keep the stamps near 9.5 KiB of summary, in metadata every reader of
  the table loads, and the request under half its 64 KiB cap. A bound claim
  of more than 256 members can exist only where a database below `0.3` made
  it.
  The update refuses on no publication's shape: such a claim, with an
  attempt or without one, comes through it, names no ledger
  (`lakehouse.publication_stamp_ledger`) and is sent unstamped, judged by
  its whole-list input digest as at `0.2`. So a tail that returns it to
  unsent strands nothing, and re-claiming it with its own members returns
  its digest whatever their number, so the scheduler's claim-then-dispatch
  retry still works after the update. A stamped job with more than 256 members is still
  refused before the catalog is read; no SQL produces one, so that refusal
  is defensive.
- **A refusal holds its operation.** At `0.2` a refusal rolled back with
  the dispatch, and discovery kept reporting the claim as `send`, so a
  scheduler retried it, and a retry after the carrier left the retained
  metadata would have published its rows again. From `0.3` the native
  dispatcher, `lakehouse.dispatch_managed_publication_send`, records the
  carrier in `publication_claims.refused_snapshot_id`, in its own
  transaction before it raises the refusal, through
  `lakehouse.record_publication_refusal`; like every durable record of the
  ledger, it is flushed locally first, whatever the dispatcher's role sets
  for `synchronous_commit`. The recorder acts only for the role a native
  send grant names for the claim's binding, judged by the session user, at
  the owning generation, before any attempt; it returns false for anyone
  else, and it takes no lock on the claim until it has read that the
  caller holds such a grant, and the grant must be unexpired. When it
  declines because the operation has moved on since the dispatch began, the
  refusal's detail says that the operation or its approval changed during
  the dispatch and no hold was recorded; the prepare-only diagnostic and a
  database below `0.3` never attempt a record and say nothing of a race. Any role may call it, so no deployment needs
  a new grant for a refusal to hold. Discovery reports a held operation as
  `hold`. The send scope refuses a dispatch of one ("managed publication is
  held: snapshot N on main refused it") before any catalog request, and
  `lakehouse.authorize_publication_send` refuses one too, so a body
  prepared before the hold cannot create an attempt on its own. Only the
  operator releases it, with
  `lakehouse.release_publication_refusal(op)`, which returns the snapshot
  that held it; the next dispatch judges `main` again. The prepare-only
  diagnostic records nothing. So does the Rust worker library: it reports
  a refusal and leaves recording to the ledger built on it. The reference
  ledger honours a recorded hold and does not drive the claim.

**Stage 3 as built (2026-12-18).** The `0.3` to `0.4` upgrade script
carries it.

- **The judge.** When the walk meets a stamped carrier whose whole-list
  input digest is not the claim's, it reads the carrier's stage-2 stamps.
  A carrier with no `pgdatalake.send-ledger-id`, with another ledger's, or
  with malformed lists is refused as before: there is nothing to judge it
  by. A carrier of this ledger with well-formed lists is judged member by
  member: a claim member it lists with that member's own digest is already
  in the lake. If it holds none of them the walk passes it over and
  continues; if it holds some or all, the preparation is an adoption.
- **The adoption.** `lakehouse.adopt_carried_members(op, generation,
  snapshot, members)` marks those members published at that carrier and
  releases the claim: its member rows and the claim row go, so discovery
  offers the remainder unclaimed and a new claim sends it. Its walk passes
  the carrier over, because the carrier holds none of the remainder. The
  function acts only for a superuser session or the role an unexpired
  native send grant names for the claim's binding, as the refusal recorder
  does, at the owning generation, for a
  claim with no attempt and no hold; it takes no lock until it has read
  that the caller is entitled, and it flushes locally like every durable
  record of the ledger. It verifies nothing, so that check is its only
  fence. Any role may call it, so no deployment needs a new
  grant for a cut carrier to be resolved.
- **No attempt, no certification.** The carrier also holds rows the restore
  undid, so certifying it would show rows the local table no longer has.
  Adoption writes no attempt and verifies nothing: reads stay below that
  carrier, on the overlay, until the table is re-enrolled (stage 4). The
  overlay is bounded, so the operator re-enrols the table before it
  fills. The adopted member is served from the overlay alone, so its
  payload must stay retained while any read depends on that overlay: no
  path reclaims a payload today, and one keyed on `published` would turn
  every read of such a table into `NoCompatiblePin`.
- **What a pass-over changes.** A carrier of this ledger that holds none
  of the claim's members is passed over for the remainder's sake: a new
  claim of it would otherwise meet the carrier it was cut from and be
  refused again. The judge knows the ledger and the members, not the
  lineage, so the same rule meets a carrier another lineage of this
  database left, and two lineages of one database on one remote table are
  no longer parted by a refusal ("Changed at `0.4`", above).
- **The dispatcher.** The native dispatch records the adoption in its own
  transaction and receipts `{"status":"adopted","snapshot_id":C,
  "members":n}` only once the ledger has made it. A database still at
  `0.3` has no function to adopt with, so there a dispatch adopts nothing:
  it raises `42883`, "managed publication adoption requires extension
  0.4", names the carrier in its detail, and holds the operation through
  the recorder `0.3` already has. Left dispatchable, a retry after the
  carrier left the retained metadata would send the claim whole, the
  hazard a refusal's hold closed. The hold outlives the update to `0.4`:
  the operator releases it with `lakehouse.release_publication_refusal`,
  and the next dispatch adopts. When the ledger declines, because the
  operation or its approval changed during the dispatch or the role's
  grant expired, the dispatch raises `55000`, "managed publication
  adoption was declined: nothing was adopted", and the next dispatch
  judges `main` again. The prepare-only diagnostic at `0.4` reports the
  adoption a dispatch would make,
  `{"status":"adopted","carried_snapshot":C,"members":n}`, and records
  nothing; below `0.4` it raises the same `42883` and records nothing. The
  Rust worker library reports the members and the generation the dispatch
  acquired the claim at, and leaves the adoption to the ledger built on
  it; the reference ledger performs it and fails the dispatch when the
  ledger declines.
- **A hold from before `0.4`.** A cut carrier refused at `0.3`, by binaries
  at `0.3` or by later binaries ahead of the extension, left its operation
  held. After the update the operator releases it with
  `lakehouse.release_publication_refusal`, and the next dispatch adopts.

**Stage 4 as built (2026-12-19).** The `0.4` to `0.5` upgrade script
carries it.

- **The procedure.** `lakehouse.reenrol_managed_capture(target,
  incarnation_id, binding_id, expected_head)` enrols a table again as a new
  lineage at its first generation and anchors its reads at the lake head the
  operator attests, in one transaction with the table locked exclusively, so
  nothing captures or publishes meanwhile. The publication server is the old
  binding's, never the caller's, so a table cannot be enrolled somewhere
  else by mistake. The function is revoked from PUBLIC and runs under a
  fixed `search_path`, as enrolment does. Unlike enrolment it runs as its
  owner: an operator who is neither a superuser nor the extension's owner
  needs USAGE on the schema and EXECUTE, and nothing else. Under the
  caller's privileges that operator would need the right to update the
  staged table, which the lock requires, a privilege on each ledger table
  and function the body uses, and the right to read `pg_user_mapping`, a
  system catalog, for each reader grant carried. The record is durable
  like every ledger record: it is flushed locally first.
- **The drain and the head.** It refuses while any bound row of the table is
  unpublished, and while any publication of any of the table's bindings is
  open: a claim unverified, an attempt pending or a refusal held. Stage 3
  makes the drain possible, because the publisher sends a cut claim's
  remainder above the carrier. The head is `main`'s, read after the drain.
  The procedure reads no catalog, so it takes a head it cannot place as
  attested; but it refuses one this ledger published above, whether a
  publication of the table was built on it or the ledger's own record
  shows a publication it verified for the table after it, because
  anchored there the rows above it would be served by neither the lake
  nor the overlay. The record cannot order a proposal that names no
  sequence number. The attested head's own proposal naming none lets
  that head through, and a later publication whose proposal names none
  is never the one that refuses a head, though a numbered one beside it
  still does. The transport's own proposals always carry one, so this
  takes a foreign or unparseable proposal. A wrong head it cannot place
  lasts until the table is
  enrolled again: one behind `main`'s head leaves the rows published after
  it in no read, with no error, and one off `main`'s retained ancestry
  fails every read.
- **What stays.** The old lineage is retired with its send grant and is
  never enrolled again: only the same lineage, generation after
  generation, could have been, and retirement removes it. Its rows
  keep their binding, and its anchor and claim history stay. Nothing is
  copied, rebound or deleted. Reads see only the new lineage's rows, since
  `get_managed_read_visible_segments` filters by incarnation, so the old
  rows are invisible to them and the lake at the head serves them.
- **What follows the table.** Each unrevoked, unexpired read grant of the
  old binding, each unexpired lookup approval, and its send grant if it
  stood. A lookup approval follows because a send of the new lineage that
  loses its catalog reply needs one to be confirmed. A read grant that can
  no longer be given, because its role or its mapping is gone or is no
  longer a reader's, does not stop the table: the receipt's
  `read_grants_not_carried` names it, and the operator decides. Native
  send approvals carry credentials and expiry and are not carried: the
  procedure reports how many unexpired ones the old binding holds, and
  the operator approves them again.
- **The decision.** Rows a restore undid are in the lake at or below the
  head, and naming the head, `main`'s head read after the drain, is the
  decision to serve them again. Reads at
  snapshots older than the head are no longer served with an overlay,
  because a pin must end at the lineage's enrollment snapshot. This is not
  an online re-anchor: the table is locked while the procedure runs.
- **Why the anchor is not moved in place.** The read gives the anchor an
  empty member list, so every row published below a moved anchor would read
  as absent from it and be overlaid on its own copy in the lake. Counting
  those rows as present would change the reader's contract. A new lineage
  owns no older row, so the contract holds.

Acceptance. The
[chain fixture](../../../src/test/lakehouse/fixtures/publication-chain-check.py)
pins, without a catalog, 601 verified publications whose newest has the
smallest id: 301 verified at `0.1` and ordered by the upgrade, 300 at
`0.2`, and one proposal with no sequence number. The chain keeps the
newest 512 in order through its index, and another lineage's newer
publication on the same table stays out of it. The lost-tail scenario of
the
[native dispatch fixture](../../../src/test/lakehouse/fixtures/native-managed-dispatch-check.py)
rewinds a published table as a tail does, twice over, with the attempt
lost and again with the claim lost. Each time the prepare-only diagnostic
reports `carried`, the dispatcher records the carrier's proposal and
receipts `carried`, the claim stays unverified, and the lookup role
verifies it, with no catalog write. A claim of other members is then
refused by name. At `0.3` that refusal holds the operation: discovery
reports `hold`, a second dispatch is refused as held with no catalog
request, a body cannot be authorized on it while it is held, the
recorder leaves no lock for a session that logs in as the lookup role,
the dispatcher's role cannot release it, and once the operator releases it
the next dispatch is refused again by the walk. The carrier
the first dispatch sent holds the three stamps, with the digest SQL
derives from the sealed member inputs. The
[restart fixture](../../../src/test/lakehouse/fixtures/bound-publication-restart.py)
runs the same recovery with the Rust worker. The
[standby fixture](../../../src/test/lakehouse/fixtures/publisher-standby-check.sh)
shows `start_publisher()` returning false on a standby with no worker
before or after promotion, and true once promoted. The Rust tests pin the
judgment itself: an ordinary send and another writer's carrier are never
refused, and a carried proposal can be recorded and confirmed but not
submitted. For stage 2 they pin each stamp as the claim's own member
input and never the legacy triple, the stamps on the proposal a job that
names its ledger prepares and their absence otherwise, a malformed ledger
id refused, a stamped claim of 257 members refused with no I/O, and 256
members at the widest ids within the request cap. The same native test
pins the chain's bound from stage 1: a job naming 513 verified snapshots
is refused before any I/O, and the same job with 512 prepares. The
[chain fixture](../../../src/test/lakehouse/fixtures/publication-chain-check.py)
pins that the update to `0.3` refuses on no publication's shape: two
claims of 257 members made at `0.2` come through it, and neither names a
ledger; a claim of exactly 256 does; and an owner's direct claim of 257
bound members is refused like the scheduler's. The version test pins the
256-member claim refusal, the new functions' privileges and the shared
claim function's cap. For stage 3 the
[native dispatch fixture](../../../src/test/lakehouse/fixtures/native-managed-dispatch-check.py)
turns the same carrier into this ledger's own and pins the cut: one of the
claim's two members is adopted at the carrier, the claim is released with
no attempt and no recency row, discovery offers the remainder, a new claim
sends it beside the carrier, and the table holds each row once. The same
scenario stays at `0.3` until the cut: there the diagnostic and a dispatch
raise `42883` and nothing is adopted, the dispatch holds the claim as a
refusal at `0.3` does, and after the update to `0.4` the hold refuses a
dispatch with no catalog request until the operator releases it. At `0.4`
the diagnostic reports the adoption a dispatch would make and records
nothing. After the update a role whose grant expired adopts nothing
where the same call with the grant standing adopts, and a dispatch whose
claim advanced during the judge's catalog read reports the decline with
the claim unchanged. The
[restart fixture](../../../src/test/lakehouse/fixtures/bound-publication-restart.py)
drives the reference ledger in its crash-recovery case on the admitted
transport. A cut claim another owner advanced while the judge's catalog
read was paused has its adoption declined: the dispatch fails, nothing is
adopted and nothing is sent. A dispatch that then acquires the claim at
its new generation adopts with one metadata read, no catalog write and no
attempt, and the remainder is offered unclaimed. The Rust
tests pin the judge itself: a member listed with its own digest is
adopted, one listed with another digest is not, a carrier holding none of
the claim's members is passed over and the walk continues, and a carrier
without this ledger's well-formed stamps is refused. The judge reads the
ledger and the members and is told no lineage, so that pass-over holds
whichever lineage of this database left the carrier ("Changed at `0.4`"). The
[re-enrolment fixture](../../../src/test/lakehouse/fixtures/publication-reenrol-check.py)
pins stage 4 without a catalog: each precondition refused by name (an
unpublished row, an open claim, a missing attestation, a lineage or binding
already in use, a table with no active binding, a publication server that no
longer exists). A head this ledger published above is refused by name, and
the ledger is untouched. Then one call, by an operator role that holds
EXECUTE and no privilege on the table or a ledger table, leaves a new
lineage at its first generation, anchored at the attested head, with two
read grants, one lookup approval and the send grant carried and the
retired lineage's send grant revoked; a third read grant whose mapping
is no longer a reader's is named in the receipt and left where it was,
and it is read before the grants that are carried, so the loop goes on
past a reported grant; with the first two roles swapped, the pin still
holds. A revoked and an expired read grant do not follow, an expired
lookup approval does not follow, what follows keeps its expiry (the
carried readers' grants run for two hours, so a carry that grants the
default fifteen minutes is seen), of two native send approvals the
receipt counts one to repeat, and another table's read grant, native
send approval and lookup approval are neither carried nor counted. The same role without EXECUTE is
refused with `42501` before the table is locked or read, and with EXECUTE
alone it later receives the refusal that the publication server is gone.
The old row keeps its binding and is absent from the new lineage's visible
segments, a pin below the new anchor is refused, a new capture lands on the
new lineage and claims with the carried grant, and a table with a row
unpublished cannot be enrolled twice. A retired lineage is not the next
generation of the one that replaced it; and once the state holds no
lineage, the rule that an incarnation which already has a binding is never
enrolled again refuses it, where a fresh one is enrolled.

What stays open in every stage: a carrier whose snapshot has left the
retained metadata; a database that shares one ledger by copy before a
rotation, which is one ledger to this protocol as it is to the legacy one;
and the stamps, which are content-derived and not signed.
