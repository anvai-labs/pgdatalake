# 21c · Can two grants retain one Parquet range?

**2026-12-30 · Sharing proposal.** Yes, for a restricted set of complete RAM
fills, if the host can prove the domain and the owner can preserve
independent admission and eviction. Neither prerequisite is established
for a live profile. Keep [21a](21a-instance-ranges.md) in force everywhere.
No new serving authority or release change. [C2a](#c2a--pricing-a-scoped-fill)
implements shared accounting logic on the existing partitioned path only.

## Decision

A payroll analyst and an assistant might use the same connection pool,
different roles, a common user mapping or different remote credentials.
Count distinct authorized reads and exact intervals before estimating
duplication. An agent label establishes none of these identities.

| Option | First demand under a new mapping B | Retained body for two equal fills of size b | Exposure and decision |
|---|---|---|---|
| Current scoped files | B fetches its bytes | 2b when both remain resident | Independent entries. Keep as control and fallback |
| Link completed allocations | B fetches its bytes before any comparison | b plus separate records and comparison costs | Investigate in isolation. Preserves cold starts. Can stop here |
| Serve on independent proof | B obtains its own live provider decision and trusted equivalence evidence before lookup | b on a qualified hit | Changes access patterns, revocation and provider traffic. Requires a separate decision |
| Common credential or list of users on a file | No proof of B's rights | Irrelevant | Reject. Cannot express current SQL, storage or key policy |

The second option only changes what survives the read. It cannot remove
B's first transfer, authorize a waiter, share a decode or save the copies
to and from the owner. A one-byte probe in the third option could replace
one full GET with one smaller GET and save **zero requests**. For K
otherwise necessary body requests compare K to V validation requests
plus M misses, counting witness acquisition, retries and other reads
separately. No savings follow from a hit count.

### Evidence and its limits

The [loopback probe](../../../scripts/perf/instance_cache_probe.py)
on [the #830 candidate](https://github.com/anvai-labs/pgdatalake/commit/a696edbb15a9957e6d3cc570a9771c1ec531d019)
used 12 synthetic files, Linux fork, two initial workers without leader
participation, no shared spill and tracked admission off. Selected
observations from 14 steps, in bytes except for entries, follow.

| Step | Parquet origin | Owner RAM delivered | Owner entries | Owner charge |
|---|---:|---:|---:|---:|
| Workers fill | 2,887,776 | 0 | 12 | 2,934,880 |
| Fresh workers, second connection or managed after FDW, each | 12 | 2,887,776 | 12 | 2,934,880 |
| Drop and recreate mapping | 2,887,776 | 0 | 24 | 5,864,640 |
| Repeat with replacement | 12 | 2,887,776 | 24 | 5,864,640 |

One-byte probes explain the 12. The second fill added 2,929,760 charged
bytes (5,864,640 minus 2,934,880). That exceeds the second transfer by
41,984 bytes. Owner charges include bookkeeping. At most 2,887,776
of those newly transferred bytes could match earlier bodies. The record
has no pairwise byte comparison, interval inventory or domain proof.
The proven recoverable lower bound is zero. Added metadata can make
net savings negative. Backend samples after the statement miss worker
peaks. Recreating one mapping demonstrates churn. It measures neither
two tenants nor concurrent agent frequency, policy compatibility,
provider costs or latency. No live provider or performance result.

## Dependencies

```text
  host                                      Anvai Lake I/O
  role + columns + view + policy
  catalog + cut + schema + deletes ------> bind one eligible file lease
  trusted domain and generation ---------> check provider under this grant
                                                  |
                                    complete verified demand only
                                                  |
                                     scoped file and range index
                                      /                       \
                       A access record                         B access record
                        grant A, clock A                       grant B, clock B
                                   \                           /
                                    +---- immutable RAM ------+
                                          physical receipt
                                                  |
                                 scoped lookup and funded copy
  exact visibility and execution <------- typed Arrow batches
```

Arrows describe dependencies. Each reader can follow only its own
record. The owner never returns a payload ID as a read capability.

| Contract | Decision it owns | Consequence here |
|---|---|---|
| [09](../09-security.md), [03b](03b-managed-capture-binding.md), [03c](03c-managed-rls.md) | Host privileges, capture and enforcement | Resolve view check-as and invoker separately. Check referenced columns, including predicates. Keep masks, barriers, required inputs and error order |
| [06b](06b-scoped-read-handoff.md), [06c](06c-governed-published-read.md), [06e](06e-lake-io-transition.md#generation-evidence) | Grant, exact published cut, membership, generation and loss | No new bound route. No latest-head retry or transfer of a grant |
| [15 §6](../15-staged-writes-and-caching.md), [21 §6.5](../21-cache-performance-plan.md), [23](../23-reader-reuse.md#cold-identity--2026-12-14) | One handle decision across footer, lookahead, sync and async reads, subsequent misses and rescan | Decline the optimization for the file before the first read if a route can escape the pin |
| [21a](21a-instance-ranges.md), [21b](21b-parquet-metadata.md), [descriptor decision](../ADR-parquet-metadata.md) | Owner, transport and independent backend parse reuse | Change only backing for eligible raw ranges. Keep descriptor acquisition and decoder binding |
| [06h](06h-lake-io-frame.md), [06a](06a-release-contract.md) | Shared Reader and package boundaries | One implementation beneath the existing range owner. Keep the private PostgreSQL bridge, ABI, ScanUnit and consumer pins unchanged |
| [06l](06l-scan-controls.md#scan-evidence), [08d](08d-join-cardinality.md#implementation-gates) | Scoped observations and host decisions | No new evidence or preferences wire. Missing evidence stays unknown. No join, cost, visibility or scheduling decision in storage |

In [FDW](../../../src/backend/access/lakehouse/fdw.c) and
[managed reads](../../../src/backend/access/lakehouse/tableam.c), repeat
host admission on execution, including prepared plans and pooled role
changes. Apply native security quals to the visible rows after the
published base, applicable deletes and staged overlay. Keep mandatory
protected opens even for a disjoint file. No cached count, pruning right,
policy bitmap, hidden field or delete result crosses opens. Keep protected
and representation-sensitive reads out of the first sharing profile.
Only the adapter converts Arrow values to PostgreSQL values.

## Identity and trust

### Existing route

A leader, parallel worker and second backend are separate processes.
Helper threads share a process. Workers reconstruct their own handles.
[Attachment](../../../src/backend/access/lakehouse/instance_cache.c)
and [attach_catalog](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance.rs)
partition eligible static unbound PostgreSQL reads by database, mapping
role, server and mapping OIDs, then individually length-framed catalog
endpoint, warehouse, namespace and table bytes. A SQL alias is absent.
[range_id and bind_in](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges.rs)
add a tagged domain, [storage handle](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/storage/identity.rs)
including bucket, endpoint, region, credential identity and path style,
table UUID, snapshot, schema and full object key fingerprint. Metadata
authority alone omits distinctions used by the handle.

Length and strong validator are checked **against** the scoped file
candidate. Folding them into its lookup key alone would turn a mismatch
into a cold miss. Keep that check. Coverage consists of complete half-open
intervals under the file. Two eligible aliases of one published cut may
already hit. A new mapping starts cold. A validated lease bypasses
[handle block fills](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/cache.rs).
Whole manifests and unsupported-validator handle reads can remain there.
Remote handle entries retire with the last clone. Local roots, the
[Iceberg store](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/store.rs)
and backend descriptors have separate lifetimes. Keep the opt-in descriptor
ceiling of 13% inside the block budget. No parsed or decrypted sharing.

### Proposed records

1. **Scoped access.** Retain the entire existing partition. Also bind the
   installation, effective principal and check-as context, authenticated
   grant, mapping incarnation, credential and policy generations, approved
   root, profile and domain revision. The host supplies these from its
   control plane and execution context. OID reuse, credential equality
   and identical SQL confer no continuity. Keep verified length, validator,
   generation witness, coverage, recency and reference per scope. Keep
   expiry, cancellation and validation evidence with the corresponding
   grant or lease. No permission list on the allocation.
2. **Physical candidate.** Use a separate owner-local directory with
   versioned, fixed-width or individually framed fields. Require one
   approved installation, database, tenant, key and isolation domain
   revision, catalog route, server, table UUID, snapshot, schema, trusted
   provider namespace including endpoint, region, addressing, bucket,
   root and full object key, immutable generation, strong validator,
   object length, exact representation including encoding and transform
   context, start and size. Require positive size and checked end within
   length. Only the explicitly enrolled grant identities may vary.
   Compare all fields and every byte before linking. A digest may
   shortlist candidates. Collisions, partial overlaps, adjacent spans,
   gaps assembled from hits and promotions never qualify by themselves.
3. **Trust source.** The administrator must enumerate permitted principals,
   mappings, namespace and key boundary and fence changes with a monotonic
   revision. Start with direct whole-object static grants on immutable,
   untransformed unencrypted objects. Exclude unknown, bound, local,
   vended, metered, prefix-only, range-restricted, differently routed,
   encrypted and policy-dependent representations, metadata objects,
   delete files and unpublished data. Require enforced immutability for
   the life of the pin or authenticated publisher evidence binding it to
   the exact generation. Verify a version or bound validator on first
   payload and every miss, even after eviction, restart or bypass. A
   digest requires verified chunks or verification of the entire object
   before delivery. Keep metadata and deletes independently pinned.
   Equal bytes today cannot repair missing publication evidence.

Current private Publish carries an opaque scoped ID, length, tag, interval
and body. It cannot establish that two grants belong together. Budget
peer authentication identifies a process. SQL authority stays in the host.
Before integration require a versioned private binding from a trusted host
to a bounded owner registration for this peer generation, owner epoch,
scope, evidence and expiry. Reject stale or replayed bindings. Authenticate
the producer and recheck fences at commit and delivery. If the owner cannot
establish this trust, leave linking off. No raw secrets, paths with
credentials, reusable tokens or public IDs. Keep the existing 512-byte
request header, 8 MiB body and 16 KiB status bounds. Negotiate support
before use. Unknown peers keep the independent protocol.

## Decide access at open, reuse the pin on reads

**2026-12-30 · Design refinement.** Put the strategy choice in the
trusted opener. Keep catalog code, SQL identity and permission evaluation
out of block lookup. The current scoped lookup still takes an opaque file
identity. An object-only lookup exposed to callers would discard the
binding that makes this safe.

```text
 [1] host admits the operation (09, 03b, 03c) -----------------> deny
                   |
 [2] resolve declared source and membership (06b, 06e, 09c)
           |                                      |
     Iceberg snapshot                    independent plain files
     schema, manifests, deletes          exact pin or closed inventory
           |                                      |
 [3] bind an authorized object (23, 21c)          | authorize each part
           |                               verify complete file today
     choose one lease or ordinary I/O             |
           |                                      |
 [4] eligible lease, first demand                 |
     cold GET / scoped validation                 |
           |                                      |
 [5] pinned ranges (21a, 21b, 21e)               |
     hit -> copy   gap -> conditional GET         |
           |                                      |
 [6] decode Parquet in Anvai Lake I/O <-----------+
           |
     table visibility on table path only
     host policy and permitted output
           |
 [7] qualify against 21d and record in 06o
```

### Which permission can be reused

- **Operation.** Authorize each execution, including columns used by
  filters, check-as role and policy. Keep row security and masks at their
  enforcement points. A trusted reader may need a footer, dictionary,
  delete key or coalesced range spanning unselected columns. A column
  grant alone cannot authorize raw file delivery. If only a provider
  can enforce the policy, use its [governed route](06c-governed-published-read.md)
  or refuse. No access to the underlying shared file from that result.
- **Membership.** [Catalog loading](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/table_reader.rs)
  can reuse an eligible table answer within its existing clock.
  [Snapshot planning](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/scan.rs)
  binds the authorized cut and applicable deletes. Each [metadata check](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/validate.rs)
  has its own scope. A confirmed list can satisfy its statement check.
  Success for a manifest cannot authorize its data or delete objects.
- **Storage.** An [S3 policy](https://docs.aws.amazon.com/AmazonS3/latest/userguide/access-policy-language-overview.html)
  can cover many keys under a prefix. An allowed [GetObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)
  proves the provider accepted that request at that time. A sibling
  can have an explicit deny. A version can require a different action.
  The signing principal can be a service acting for many SQL users.
  A conditional range response can supply both that storage check and
  validator evidence. It cannot establish table membership, other
  readers' rights or the publisher's intended version on its own.
- **Reuse.** Separate permission to use an already retained representation
  from permission to fetch. For the first profile require independent
  acquisition and keep a private grant history per scope. Physical
  storage may omit user identity only **behind** an admitted reference
  inside the approved domain. Apply revocation, expiry, cancellation,
  quotas and delivery fences to that reference. Never search by bare
  path and byte offset, even on a warm system.

### One dispatch point per file

Use the existing [handle strategy](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/authority.rs)
and [task opener](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_binding/read_task.rs).
Factor the eligible Parquet binding decision into one internal helper
there if another strategy is added. Accept the trusted task, opened
handle, generation requirements and owner policy. Return a bound reader
or an error. No caller-supplied authorization Boolean or new SQL switch.

| Trusted input | Work selected at open | Work avoided |
|---|---|---|
| Ordinary Iceberg task with eligible explicit static mapping and its own statement handle | Select `bind` and one range owner. Same-handle aliases can reuse an existing lease | No catalog or ACL call inside the range loop |
| Enrolled recorded task with required generation | Select `bind_embedded` with its own task lease, even with retention disabled. Preserve validation grant checks on both sides of the eligible hit | No second cache implementation or speculative footer bypass |
| Other table task | Keep its existing handle and checks. A bound scan does not inherit the ordinary PostgreSQL sharing grant. Missing mandatory evidence fails | No new enrollment or comparison work |
| [Direct Parquet](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet/direct.rs) | Host grants all physical rows and authenticates the whole object. For a [published dataset](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet/publication.rs), authorize the generation and every part on open or reopen | No Iceberg catalog calls or shared range lease. A whole-file digest requires verification of the entire object before use |
| Future [plain dataset](09c-parquet-resolution.md) with a range-capable grant | Bind its own inventory, object and authenticated version or verified chunks under [06e](06e-lake-io-transition.md#generation-evidence). Use a distinct domain and the same range machinery only after qualification | No invented snapshot or table fallback. An already authenticated inventory needs no discovery |

Keep source selection independent of retention. A named dataset may be
plain Parquet. A pinned Iceberg read still has table semantics. Never
retry a denied table through the direct reader. Carry the same bound
handle through footer, index, lookahead, prefetch and data reads or
decline the optimization before I/O. Do not pass an unbound key to the
range owner. Keep the opener and typed state private to the process.
Crossing IPC still requires the trusted registration described above.

### Count requests per lease

[`Lease::read_pinned`](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges.rs)
initializes the ordinary pin lazily. For one eligible object, a new
lease, three disjoint demanded intervals and a qualifying validator,
assume no retries, coalescing, prefetch or age exemption. Exclude
catalog and metadata traffic from these data GET counts.

| Starting state | Validation GETs | Data GETs |
|---|---:|---:|
| Cold for this grant, even if another grant is warm | 0 | 3 including the first demand |
| Own scoped candidate covers all intervals | 1 | 0 |
| Own candidate covers two intervals | 1 | 1 conditional |
| Already pinned lease, all covered | 0 | 0 |

Keep the initial scoped candidate check separate from delivery. A
validation refusal ends the read. A hit after pinning still checks
object bounds, current cache eligibility and any required local fences.
Perform provider I/O for uncovered demand under the pin. Never repeat a
remote policy call solely because the decoder moved to another block.
A profile requiring fresher evidence must keep that obligation or stay
out. The [alternative serving decision](#alternative-requiring-new-serving-authority)
retains its own proof requirement. Skipping even that probe on the
strength of a catalog-issued grant would require a separately approved
contract explicitly authorizing cached delivery for these exact
generations, with expiry, revocation and enforcement evidence. No such
grant is assumed here.


## One implementation in Anvai Lake I/O

**2026-12-30 · Proposed placement and adoption gates.** Keep the
[shared Reader boundary](06e-lake-io-transition.md) in the current
Rust tree. Share the implementation across hosts. Each deployment
provisions its own owner and isolation domains. Installing the same
library confers no right to share resident memory across deployments.

```text
  PostgreSQL                  embedded Rust / Python        ProximaDB
  FDW / managed               recorded read or direct        operator
  cursor / RLS                host grant and lifetime        host grant
        |                              |                         |
        +---------- admitted tasks, limits, cancellation --------+
                                       |
                          Anvai Lake I/O Reader
                 file binding -> version and access checks
                             /                    \
                 direct / bypass           eligible ranges
                           |               /              \
                           |       process handle       PG transport
                           |               \              /
                           |               ReaderCache per owner
                           |                      |
                           +--- verified bytes ---+
                                       |
                                 Parquet decode
                                       |
                             typed Arrow batches
                                       |
                       host visibility and execution
```

**Implementation order.** First test in Rust without PostgreSQL. Put
generation checks and interval planning in [ranges](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges.rs).
Put candidate matching, quota checks, atomic install, pins, victim
selection and final release in the common [owner](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/owner.rs)
used by both process handles and the instance service. Use the common
[metadata validator](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/validate.rs)
and [block cache](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/cache.rs)
for the separate local-body proposal. Test the [21e](21e-cache-sizing.md)
charge and target calculations as pure Rust with host-supplied bounds
and demand. Share the byte and slot accounting contract. The host
implements grant, release, scheduling, pressure and recovery with its
own authority. Require an equivalent capacity bound before an embedded
owner can participate. The offline fixture stays an independent test
model, outside the runtime dependency graph.

Keep [PostgreSQL IPC](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance.rs),
DSM, peer generation and configuration in the PostgreSQL integration.
Keep the Rust owner handle in process for embedded deployments. Pass a
trusted binding at open and a cancellation and lifetime guard through
delivery. Avoid wrapper-specific caches, repeated policy calls from
decoders and per-row adapter callbacks. No automatic switch to a new
sharing policy when upgrading a library.

| Path and existing seam | What can inherit common work | Separate proof before adoption |
|---|---|---|
| [FDW](../../../src/backend/access/lakehouse/fdw_exec.c) | Eligible static published reads through the task opener | Compare fork and stock builds with identical rows, errors and requests. Exercise check-as roles, workers, prepared plans and a changed mapping |
| [Managed](../../../src/backend/access/lakehouse/tableam.c) | Same eligible published extents as FDW at a matching identity and cut | Keep host snapshot, staged rows, tombstones and private state out of shared storage. Compare staged-only, mixed and published scans with an independent row oracle |
| [Cursors](../23-reader-reuse.md) on both paths | Reuse the bound reader for the admitted scan | Keep the portal snapshot, planned pointer and scan opening distinct. Pause across an external commit, reload, eviction and owner loss. Test close, cancellation, rescan and complete credit release |
| [Protected managed reads](03c-managed-rls.md) | Common I/O and decoding only where already permitted | Keep cross-grant links off. Keep mandatory opens and PostgreSQL policy evaluation. Compare a protected heap including hidden columns, zero visible rows and policy change. Preserve unsupported-path refusals |
| [Recorded Rust reads](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/published_reader/run.rs) | `RunReadOptions::with_reader_cache` supplies a process handle for an eligible domain. Retain required validator checks even without retention | Reauthorize each open and batch as required. Test thread clones, absent identity, revoked grants, cancellation, EOF and held batches. Direct whole files retain the independent contract above |
| [Python](../../../src/backend/access/lakehouse/core/pgdatalake-python/src/lib.rs) | The Glue binding can pass that Rust cache through its options | Require a separate consumer restart and pinned installed wheel. Verify callback failures, Arrow ownership, revocation and release after the last retained batch. No PostgreSQL socket |
| [ProximaDB](21a-instance-ranges.md) | An independently pinned operator can pass a Rust handle to its admitted scan threads | Require a separate consumer restart and pin. Verify native catalog identity, worker grants, cancellation, EOF and retained buffers against the same vectors. No deployment inferred from an API |

**Cursor timing.** [DECLARE](../../../src/backend/commands/portalcmds.c)
starts the portal with the active PostgreSQL snapshot. A staged managed
read uses one registered snapshot for the base pointer and local delta.
Separately, [statement scope](../../../src/backend/access/lakehouse/reader_scope.c)
can adopt the planning cycle's table answer. An ordinary FDW row scan
and parallel-aware managed leader open at executor start. A serial
managed scan opens at first fetch and can still consume the pointer
planned at DECLARE or Bind. The dedicated foreign whole-table count
can load at first fetch without a planned answer. Preserve each
route's existing resolution and failure rules. A cache hit cannot move
any of these boundaries. Replay the [paused portal case](../../../src/test/lakehouse/fixtures/managed-parallel-check.py)
with a commit between Bind and first Execute, with and without a
retained range. Compare adopted and fresh lookups with their own
uncached controls, recording the exact pointer and load count in each.

For each eligible route replay the same [21d](21d-payload-tests.md)
traces with disabled, partitioned and candidate retention. Compare
independent visible row bags, request intervals, grants, final bytes
and slots, and error order. For excluded routes require unchanged
results and **zero** new links. Record the actual source, binary, host
and profile per [06a](06a-release-contract.md) and [06o](06o-portable-advice.md#shared-range-payloads).
No consumer uses the proposed linking or automatic sizing today.


## Open and delivery

```text
                       Today                         Proposed retention
 A admits, cold    ->  GET A, check, retain A    ->  same, install A -> P
 B admits, cold    ->  GET B, check, retain B    ->  same GET B, compare
                                                    equal: install B -> P
                                                    no match: separate B
                                                    conflict: fail and fence
 B opens again     ->  find B's own candidate    ->  same scoped lookup
                       check B, copy B           ->  check B, copy via B
 host denies B     ->  stop before lookup        ->  same
 provider denies B ->  fail, no cached answer    ->  same, no new link
```

Read each row as a comparison. The first successful cold response
supplies the demand. No coalescing across grants, speculative domain
probe, extra fetch or wait for A. An existing scoped candidate can supply
length and tag before validation. A warm lease checks a signed conditional
body response under its own authority before serving, subject only to
[existing age rules](../23-reader-reuse.md#checks-of-data-files-that-count-for-a-while--2026-12-27).
Require exact response bounds, length, body and strong tag for new links.
A HEAD or a matching ETag alone proves too little.

The [four clocks](../../../src/backend/access/lakehouse/READER-AGES.md)
default to 600, 300, 300 and 0 seconds for configuration, table,
metadata and Parquet respectively on the preloaded fork. Validation
age zero checks on open, with no general recheck at each FETCH.
A positive data age can delay detection of revocation or deletion.
[DataAge](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/data_age.rs)
requires an eligible statement, strictly younger dispatch time, settled
matching write epoch and failure fences. Hits never renew it. Keep the
16,384-check bound outside tracked memory, maximum 600 seconds, mandatory
checks for declared cursors and PG17/18, and independent embedded
`ValidationGrant` behavior. Initially require zero data age throughout
an enrolled domain. Fence enrollment on a policy change. No widening
of any clock or reuse of another grant's history.

```text
 cursor A pins G    -> mapping replaced -> old lease keeps G on misses
                                       -> new open resolves B cold
 trusted A fence    -> reject stale work, detach A -> B still names P
 evict B, copy live -> unlink last edge -> P retired -> last pin frees P
 owner lost         -> no RAM links -> reattach ledger -> new epoch
 live eligible miss -> current grant + conditional G or fail
```

Today a mapping edit does not rewrite an admitted handle. Preserve the
host's cursor and snapshot rules. For the proposed profile recheck live
authority, scope revision, session permission, deadline and cancellation
before publication and delivery, including queued batches. Stop affected
work at a known revocation fence. Never substitute B mid-scan. A profile
requiring immediate knowledge of external revocation or a fresh decision
per range stays isolated. Host invalidation must be ordered with delivery
or the profile cannot enroll.

## Failure decisions

| Event | Required result |
|---|---|
| No approved domain, proof unavailable for optional enrollment or old owner | No domain lookup. Use ordinary independently authorized route. Missing evidence required by a requested exact mode fails |
| SQL, policy, provider denial, changed generation, malformed conditional reply, short read, expiry, cancellation | Preserve original errors and ordering. No cached rescue, weaker retry, alternate mapping or splice |
| Cold legacy response has no usable strong tag | Preserve ordinary handle-only behavior where allowed. Never link it or relax a required validator |
| Same candidate fields but unequal complete bytes | Do not link. Quarantine the optimization for that identity and investigate. Fail an exact read on evidence conflict. Never override a mandatory error |
| Transport loss, corrupt cache record, optional allocation refusal | Miss or skip retention. Deliver already verified demand if still permitted, otherwise read conditionally under the same pin and grant. Mandatory credit failure remains terminal |
| Instance read error | A client cannot purge owner entries. Preserve best-effort owner-wide check invalidation for a non-interrupt failure with the age rule attached, including rejection of late successes. Other grants may have to revalidate |
| Private or embedded failure | Preserve private HTTP quarantine, embedded grant revocation and existing non-interrupt object discard. No effect on the independent owner |

Revocation of rights and removal of bytes are separate. Only a trusted
fence or owner lifecycle event can detach a shared reference. A failed
client reports no command to evict another reader.

## Alternative requiring new serving authority

To avoid B's body, B would first need a trusted witness independent of
the cache binding both grants to the same immutable representation,
a fresh signed conditional body proof using B's credentials, and policy
allowing substitution after that proof. Verify these **before** looking
outside B's scope. Recheck at delivery, keep every missing interval
conditional and charge B normally. Without a usable witness retain
independent reads. Denial or contradiction still fails. Even a successful
prefix cannot establish equality of the remaining bytes. Require separate
provider, access-pattern, billing, timing and revocation review. Do not
implement this as a faster branch of allocation linking.

## Owner transitions

Follow the [owner prerequisites](06o-portable-advice.md#order-of-work-and-stop-conditions).
Only [scoped publication](#c2a--pricing-a-scoped-fill) below describes
the C2a implementation. The reference and pin transitions are future
work.

Use [ReaderCache](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/owner.rs)
for both adapters. Keep one scoped file LRU and its existing coverage
logic. A lease pins a generation. A reference retains a body. A temporary
pin protects a comparison, transfer or pending write. None replaces the
others. The physical directory contains weak candidates only.

| Event | Under owner synchronization | Work outside the index lock |
|---|---|---|
| Verified complete fill | Reject duplicate coverage. Snapshot file revision, exact gap, scope and owner epochs. Use a prepaid comparison slot to pin at most one matching live candidate | Reserve the worst case independently of a match. Compare complete fields and bytes against the funded incoming body. Prepare missing storage |
| Publish | Recheck grant fence, epoch, deadline, cancellation, settings, reservation, file revision, coverage, candidate incarnation, pins and fanout. Atomically install an edge and any new backing | Drop comparison pin and surplus receipts. On conflict undo the plan and decline optional retention. No partially visible edge |
| Read | Find only via a validated scoped file. Pin all required extents or report a miss | Fund the destination before copying. Recheck delivery authority. Release copies and pins even on interrupt or socket failure |
| Unlink or evict | Remove only this edge and its recency. Last edge removes the candidate immediately, even with pins | Drop dead metadata. No new lookup can rescue a retired body |
| Last pin and no edge | Retire the allocation and its non-repeating incarnation exactly once | Free storage before returning credit. Keep pending acknowledgments charged |
| Owner loss | Fence the epoch and abandon RAM, links and validation clocks | Restore the committed ledger before advertising a new address. Rebuild no rights from persistence |

Never hold the index lock for provider, disk, socket or ledger calls,
waiting or byte scans. Serialize the final decision with invalidation.
On a race where both producers saw no candidate, the second must detect
the changed directory revision and decline or repeat once under a fresh
plan. On cancellation after commit, drop transient resources and respect
any revocation fence. Retrying cannot install a second edge. Drain and
disable on identifier exhaustion. No wraparound.

### C2a · Pricing a scoped fill

**2026-12-30 · Shared Reader implementation.** The existing scoped
owner uses one [range calculation](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges.rs)
for both admission and publication. It fixes overflow when a valid
extent ends near the maximum file offset. Price the **length** of
each gap before adding overhead. The calculation applies to the
current partitioned path. The cross-grant transitions above remain
proposed.

```text
 verified response + file ID + length + validator
            |
      checked Fill ------- invalid --> return incoming credit only
            |
      estimate under lock             (funded path)
            |                          count gaps without storing them
      unlock, request credit --------> refusal skips optional retention
            |
      lock and replan <---------------------------+
            |                                     |
      price current holes                         |
            |                                     |
      trim if needed ------> retire, unlock, spill+
            |
      compare final charge with carried credit
            |
      fits -> publish all gaps       insufficient -> return credit
```

[ReaderCache](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/owner.rs)
accepts a borrowed response for a synchronous operation. Its caller
supplies previously validated bytes, authority and version evidence.
The internal fill checks bounds only. It conveys no new authority.
A dry run never retains the response or a gap vector. Commit walks
current coverage under the owner lock, collects the extents it prices
and applies that charge once to the file and resident total. Unbudgeted
publication starts with the commit walk. A conflicting file or complete
coverage skips insertion.

Keep the whole-body capacity guard and whole-file eviction order from
[21e](21e-cache-sizing.md#charge-the-right-quantity). Trimming may retire
the file being extended. After a spill, rediscover coverage and the
file header cost. Carry the original receipt until success or final
refusal. A refusal can follow eviction. It cannot install a subset of
the incoming gaps. Retain unused funded slack with the file through
its existing release path. No provider calls, new owner messages,
aliases, settings or automatic resizing are introduced.

[Owner cases](21d-payload-tests.md#c2a-partitioned-owner-cases) exercise
this prerequisite to separating receipts. The existing scope, clocks,
validation, disk format and serving decisions stay in force.


### Isolated RAM ownership

**2026-12-30 · C1b, C2b and C2c evidence.** The
[experiment](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/mod.rs)
runs under `cfg(test)` in both Reader profiles. It uses the existing
gap iterator and admission ledger. Its synthetic owner has no route
from `ReaderCache`, PostgreSQL, Python, Rust applications or ProximaDB.
[21d](21d-payload-tests.md#multi-extent-controls) maps the controls.

```text
       A verified fill                        B verified fill
             |                                      |
   pay for A file + gaps                  pay for B file + gaps
             |                                      |
      A scoped entry                     one complete new interval?
             |                                  /        \
             |                               no           yes
             |                               |        compare credit
             |                               |             |
             |                               |      exact fields + bytes
             |                               |        /     |      \
             |                               |     miss   equal   conflict
             |                               |       |      |         |
             |                               +-------+      |       fence
             |                                  |           |       object
             |                            separate B    recheck plan
             |                                              |
             +----> immutable backing <---- B scoped entry -+
                          |
            last scoped edge and last pin gone
                          |
                  free, then acknowledge
```

1. **Inputs.** A scope number stands for an already admitted grant and
   file. Both callers must supply their own complete response. The
   binding uses separate synthetic values for trust, authority, object
   coordinates, representation, generation, tag and length. A missing
   domain cannot link. Stale evidence or a weak validator fails this
   exact-read harness. It never makes a provider call.
2. **Funding.** Separate ledger instances measure logical and physical
   reservations independently. Each gap gets an extent receipt and
   a body receipt. The first extent also pays for the file. Compare
   every intersection with the same scope before clipping, even for a
   covered replay or when new credit would be refused. A contradiction
   in an isolated scope fences only that scope. The test harness has
   immutable access during this check. A synchronized implementation
   must pin the intersecting extents and compare outside the lock. Stage all
   missing ranges privately. A failed reservation drops prior receipts.
   A retired extent leaves its logical payload charge with the last
   scoped copy. The backing owns the physical receipt. The matched
   control and the linking arm both reserve one extra logical body
   during a possible comparison, even when no candidate exists.
   The ordinary partitioned trace has no enrollment. Enter the synthetic
   profile with a new RAM epoch and discard earlier entries. Inside the
   profile, zero fanout prevents new links. The matched control still
   compares approved exact candidates and keeps independent storage.
   Existing references, charges and object fences remain intact.
   Lowering or raising the limit cannot grant a new domain or clear
   evidence of a conflict.
3. **Matching.** Search at most 256 live scoped files for one complete
   response with matching coordinates. Only an entire response forming
   one new gap can enter comparison across scopes. A clipped fill checks
   overlap within its own file and funds the remaining gaps independently.
   It cannot establish agreement with another scope. Compare complete
   candidates outside the owner borrow. At full fanout
   keep an independently funded copy. The fixture scans attached
   edges without a separate index. Once an authorized donor exists,
   [bound the second scan](21d-payload-tests.md#bounded-fanout-check)
   by the number of possible references left. Never exclude a still
   attached edge from the count solely because its scope is fenced.
4. **Recheck.** A new reference-counted revision invalidates all
   pending plans on publication, removal or configuration change.
   Restart also replaces the delivery epoch. A trusted revocation
   invalidates a scope and its pending deliveries. An evidence
   contradiction fences the full bound object across the simulated
   restart, including overlapping reads. If the bounded fence list
   fills and another contradiction arrives, close the enrolled profile.
   Independent, ineligible objects remain outside that shutdown.
   This deliberately tests stricter exact-read refusal than the
   [single-interval model](fixtures/range-payloads/README.md), which
   can still retain independent copies after a conflict.
5. **Limits.** The owner exercises explicit LRU victim requests,
   ledger shrink and bounded simultaneous copies. See the
   [capacity calculation](21e-cache-sizing.md#isolated-receipt-evidence)
   for the modeled costs and the measurements still needed.

### Expiry and copy ownership

**2026-12-30 · C2, isolated Rust tests.** A synthetic host has already
admitted each test scope. Generation zero supplies the original traces'
non-expiring grant. Reissue starts an empty file with a fresh generation
even at the same deadline. The explicit revocation bit and any conflict
fence survive reissue. The grant clock only advances. Reaching a deadline
detaches that file and invalidates publications that depended on it.
Other scopes with valid grants can still deliver a pinned copy. The
deadline is independent of provider validation age.

```text
    independently verified response
                  |
       check grant and overlaps
                  |
       reserve every missing gap ---- refusal --> drop staged receipts
                  |                                      |
        compare, recheck, publish                        |
                  |                                      v
  scoped read -> count intersecting parts       free -> pending release
                  |                                      |
       fund slot + parts + destination                   v
                  |                            acknowledge original ID
        pin -> check -> assemble                         |
                  |                                return credit
        check at handoff
           /          \
     valid           stale, expired, revoked or fenced
       |                          |
    caller owns output      discard output and pins
```

Count and pin against one immutable view. Hold copy credit across
assembly until cancellation, refusal or handoff. At handoff the caller
takes responsibility for its vector. A real client needs separate
funding for any overlapping destination. During shrink refuse new
work that exceeds the changed budget, preserve outstanding receipts
and recheck authority even if output is complete. A pending release
still occupies its original record. See [delayed release controls](21d-payload-tests.md#delayed-release-controls).

During a delayed physical batch, hold every retiring logical debit,
including comparison headroom, in its original slot. Retain both
comparison inputs until the plan retires or publishes. This aligns
their release with the comparison allowance. An individual physical
reply may settle the actual allocation. Only an explicit batch retry
after the delay ends releases the held logical debits, even when
the batch had no physical messages. A separately delayed logical
acknowledgement still has to arrive. No timer restores credit.
This deliberately loses usable headroom while the batch is uncertain.
The [paired cases](21d-payload-tests.md#delayed-physical-batches)
check the consequence of refunding one side early.

Keep the live file guard, eviction and receipt grouping unchanged.
This tests transition rules. It does not run the service under lock,
prove discovery or fencing of a real grant, or satisfy the remaining
[owner and host gates](06o-portable-advice.md#order-of-work-and-stop-conditions).


### Admission through host records

C2e puts the [host table](#host-records-and-fixed-costs)
on the allocation path inside the shared Reader test build. The host
has already approved each synthetic scope. Authorization and equality
remain separate checks. A successful reservation says nothing about
access. A match across scopes buys no extra grant or record.

```text
 1  check scope, binding and overlap
                  |
 2  for each gap, reserve metadata and bytes in both views
       logical scope --------+-------- physical backing
                             |
                    either refused? ---- yes --> unwind entire plan
                             |
 3  allocate gap, repeat ----+--> reserve comparison allowance if eligible
                                              |
 4  compare pinned inputs -> recheck grant and revision -> publish
                                              |
 5  scoped hit -> fund parts and output in both views -> assemble
                                              |
 6  receiver trace only -> fresh credit -> recheck -> hand off vector
                                  |            |
                              refused       stale
                                  |            |
                          keep sender     drop both
```

The [hosted owner](21d-payload-tests.md#host-record-controls) replaces
each combined ledger with a private table. Reattach on every operation
to check reconstruction. A restart advances the epoch in both views
and clears the file directory. Keep unsettled IDs and debit the old
buffers while copies or comparisons still hold them. A receipt dropped
now settles under the current epoch. A message captured before restart
retains its old epoch and cannot settle a record.

The [receiver trace](21d-payload-tests.md#receiver-handoff) isolates
step 6 with a separate sender budget. It moves one vector under
overlapping credit. A receiver that allocates a second buffer must
fund both allocations for the full overlap. These are two test
configurations, with no live host connection or change to the
adapter, wire protocol or sharing policy.

### Host records and fixed costs

C2e repeats [combined admission](21e-cache-sizing.md#combined-admission-control)
through [two private host tables](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/funding/table.rs).
Both tables consume fixed storage in this test process even though
they check the same demand. For S records per view, add
`2 * (table_bytes(S) + align_of(AtomicU64) - 1)` to the fixture
control floor. Check the sum before allocating. Refuse excess vector
capacity. Bound S to 1 through 1,024 in the fixture. Keep the extra
logical table out of production estimates unless that design actually
uses one. Charge any live quota index by its own measured capacity.

Count **all occupied records** before each new grant, including held
releases and execution. The host applies these limits in each view.

```text
   S = 1,024 with one-byte grants and sufficient byte headroom
   0                    991                    1,023  1,024
   |---------------------|-----------------------|------|
   retention can grow    execution can still grow   drain
   ordinary execution can use any of the first 1,023
```

For S slots, ordinary execution stops at S - 1. Retention stops
`min(S - 1, clamp(floor(S / 16), 1, 32))` records earlier.
A drain may enter earlier and then counts against ordinary requests.
It still needs execution bytes and a fresh grant. Raising T cannot
restore an occupied record. At 25% reserve, T = 5,471 supports
4,104 retained bytes plus 1,367 execution bytes. A linked arm that
holds only 4,100 physically must refuse a 1,368-byte drain too.

Keep the percentage proportional to T. Keep record counts, table
bytes and the fixed control floor independent of a byte resize.
For sizing, observe peak concurrent records by class alongside
bytes and debt. Include the transient comparison record, cancelled
copies awaiting settlement and the receiver's overlap at handoff.
The test rebuilds indexes on attach and omits their allocation cost.
It establishes neither a memory high-water mark nor a latency bound.

### Process loss and pinned allocations

**2026-12-30 · C2f, isolated tests.** A scope owns its authority
and logical reference. A physical match shares only a body. Keep
both wrappers funded through the last pin. C2f extends the hosted
control floor above with a [slot-based allowance](21e-cache-sizing.md#capacity-through-eviction)
for those layouts. A zero byte target stops growth but leaves a
retired, pinned allocation in debt. Count bytes and records separately.

```text
  1. scoped files A and B -> two prepared copies + staged C
                                     |
  2. pause workers ------------------+   directory and books unlocked
                                     |
  3. revoke A, expire/reissue A, or restart
     remove B and fill D             |
                                     v
  4. compare C with pinned bytes before either handoff
            /                                  \
       equal                               different
         |                                      |
  A refused, B still valid                 fence the object
  unless the owner restarted               refuse A, B and D
            \                                  /
  5. recheck C -> reject stale or conflicting plan -> settle
```

[The controlled schedules](21d-payload-tests.md#concurrent-retirement)
pause before comparison and final delivery. The synthetic grant
clock and directory mutex exercise ordering. They do not authorize
a match by catalog, object identity or user, or qualify live locking.

**Process boundary.** The [Linux socket controls](21d-payload-tests.md#linux-owner-and-peer-exit)
use the current partitioned Reader and local protocol. A kernel
peer generation identifies the holder of a grant. It cannot decide
whether that holder may read a file, see a column or share a body.
Keep those decisions with the host. On replacement advance the epoch,
reconcile the ledger before serving, and start with empty RAM and no
positive checks. A paused client may still own a funded response. Its
credit survives owner death. Confirm exit for the exact generation
before reclaiming abandoned credit. Silence alone proves nothing.

The host image here is copied under exclusive access between requests.
No linked payload crosses the socket. Live shared-memory interruption,
catalog authorization, PostgreSQL cursors and adapter adoption remain
separate gates.

### Admission and cancellation in flight

**2026-12-30 · C2g, test only.** The host selects the permission
[once per file](#one-dispatch-point-per-file). A resolved scope in
the [explicit grant tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/privacy.rs)
stands for that decision. A version check alone cannot grant access.
In this mode a missing registration denies new work even after restart.
Earlier controls that begin with pre-admitted scopes keep that premise.

```text
  1. resolved scope -> current grant? -- no --> stop before directory
                             |
                            yes
                             v
  2. scoped file and version fence
       |                                     |
  3. funded fill                         funded copy
       |                                     |
     compare, record contradiction       check -> assemble
       |                                     |
  4. recheck before publication          recheck before delivery
       |                                     |
  5. install or discard                  hand off or discard
       +---------- settle outstanding charges ---------+
```

A reissue invalidates older work. A restart also drops registrations
and file coverage. Re-register and fund a cold fill before any new
hit. Keep revocation and contradiction fences sticky. The host must
still authenticate each new request. The model cannot tell whether
a caller is entitled to present a given scope.

[Cancellation](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/cancel.rs)
belongs to one operation. Sample it before publication, assembly
and handoff. A stopped operation cannot undo a completed installation,
clear a contradiction or cancel its sibling. Keep delayed releases
charged through acknowledgement. These are deterministic checkpoints.
A serving implementation still needs to order cancellation against
the transition itself.

For the pressure comparison keep the peer's load constant and change
only whether its file matches. Saving four physical bytes must leave
the logical copy threshold, fill refusal and eviction victim unchanged.
Compute one threshold for all arms from the two retained entries,
one slice descriptor and four output bytes. Verify both books while
the copy is pinned.
Compare denied work with an absent, resident or evicted but pinned
peer. Require unchanged receipts, directory revision and recency.
These checks say nothing about timing, provider requests, status
visibility or spill. Keep those privacy gates open.

### Issued file handles and terminal decisions

**2026-12-30 · C2h, isolated.** In the [host fixture](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/issued.rs)
only the host chooses a scope and deadline. Two in-process execution
contexts have whole-file permission for one fixed pin. Check the
context against that list, reject a different pin and refuse expired,
revoked or fenced registration before replacing anything. Issue an
opaque handle bound to the owner's incarnation, slot generation and
exact file. Each issue rotates that slot. Reuse the handle for blocks
of one open. Reissuing per block would discard the useful history.

```text
   1  host resolves context + whole-file policy + snapshot pin
                              |
   2  issue once ------------> handle (epoch, scope, generation, pin)
                              |
   3  queued work -----------> still current? ---- no ----> refuse
                              |
                  +-----------+-----------------+
                  |                             |
   4  lookup exact resident pin         check supplied response pin
      missing -> scoped demand          fund gaps and compare bytes
      mismatch -> refuse                contradiction -> fence
                  |                             |
   5  assemble funded parts             prepared fill
                  +--------------+--------------+
                                 |
   6  recheck authority, fences and applicable revision
                                 |
                 cancel <----- open -----> claim transition
                    |                            |
                 discard                  deliver or install
```

Reject an old queued handle before lookup even if its slot has a
new registration for identical bytes. Treat a fenced file as a
conflict even on a cold miss. Validation of the response cannot mint
permission. The [catalog and direct-file dispatch](#one-dispatch-point-per-file)
remains a host decision. The test uses pointer identity for trusted
in-process contexts. It cannot authenticate IPC peers, catalog
credentials, roles or column access. No new provider checks run.

[Cancellation](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/cancel.rs)
and the final claim compete for the same open state with one atomic
compare-and-exchange. An armed copy can stop between fragments.
Assembly and comparison are provisional. One side can win only once.
A winning claim orders the transition against cancellation while the
owner already controls directory access. It supplies no crash durability.
Invalid work still fails its authority or revision check. A recorded
contradiction survives cancellation. The test driver owns the optional
signal. Live host interrupt handling remains open.

### Requests per issued handle

**2026-12-31 · C2i.** The [scripted provider](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/requests.rs)
reads three disjoint four-byte ranges in order. Issue the host grant
once. A lease tracks first demand, pinned use and terminal refusal.
A fresh lease in this experiment can reuse an existing registration.
Only its own resident file can trigger validation.

```text
  1  issue for a whole file -> open a lease -> demand [12,16)
                                |
  2  own registered file? ------+--- no --> fetch and check response pin
                                +--- yes -> validate exact pin, try local
  3  verified pin -> [0,4) -> [6,10) -> deliver hits or fetch pinned gaps
  4  refusal anywhere on first demand -> stop this lease
```

| Same three demands | Validation events | Data requests | Data bytes |
|---|---:|---:|---:|
| Cold, including a warm peer only | 0 | 3 | 12 |
| Repeat within the pinned lease | 0 | 0 | 0 |
| Fresh lease over own complete trace | 1 | 0 | 0 |
| Fresh lease after retiring the last range | 1 | 1 | 4 |
| Replacement registration with warm peer | 0 | 3 | 12 |

Check exact intervals and pin arguments with independent allocations
and with at most two references. The second scope saves twelve
physical body bytes only in the linked case. Its requests stay the
same. Reissuing invalidates the old handle before any provider call.
On denial or a changed generation, retry on the failed lease must
neither issue a request nor use cached bytes. These events model
whole-range hits and misses. Validation has no simulated byte cost.
They establish no HTTP count, partial-gap strategy, timing result,
live catalog permission or adapter behavior.

### Resuming a pinned scan after owner loss

**2026-12-31 · C2o.** Keep three decisions separate in the
[interrupted transfer](21d-payload-tests.md#interrupted-transfer-with-a-paused-receiver).
The host can reconcile the receiver's charges without reopening the
file. Only a new, independent host decision can issue the replacement
registration. A resumed lease must match the original full file
binding before it can apply the original generation condition.

```text
  surviving scan constraint      new owner, empty RAM
              |                            |
              +----> fresh registration <--+-- host policy
                           |
                     exact file match? --- no --> refuse
                           |
                   own retained bytes?
                   /                 \
          no, even if peer warm       yes
                 |                     |
          conditional data       validate again
                 |                     |
          check response         hit or pinned gap
                 +----------+----------+
                            |
                fresh credit before handoff
```

Carry no positive validation result into the new lease. Do not drop
the pin on a cold miss. A changed generation ends the lease. A
replayed reservation can identify existing debt but cannot pay for
a second handoff. A paused receiver keeps its original credit until
release or confirmed exit. The test uses synthetic whole-file grants
and an in-process provider. Live authentication and IPC remain open.

### Refusal during resume and handoff

**2026-12-31 · C2p, isolated Reader.** Use the same lease state
machine for independent and linked retention. Separate optional
cache allocations from the demand and its mandatory delivery budget.

```text
  1  confirm permission and file constraint
  2  attempt funded cache copy -> if unavailable, fetch under pin
  3  require successful provider result, exact binding and bounds
  4  compare retained intersections before any optional reservation
     +-- no room or already covered -> skip retention
     +-- gaps funded -> compare candidate and recheck before commit
     +-- any other failure -> stop lease
  5  keep the pin for later demands
```

[Restart cases](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/provider_restart.rs)
cross two retention modes, three histories and five outcomes. Try
a cold resume beside a warm peer, validation of the reader's own
file and a pinned miss after eviction. Denial, cancellation, changed
generation at equal length, changed tag and expired proof each stop
the lease. An independent lease on the same registration can succeed
without reviving the failed one. Reject a matching response staged
at the grant deadline or one tick later.

At zero retention room and one byte short of comparison capacity,
a verified response remains usable without publication. At exact
fit retain it. When the copy no longer fits, check a conditional
fetch against the resident bytes. A provider failure still ends the
lease even when it uses the same `Full` error as optional staging.
The scripted return value is a byte oracle. It does not model HTTP,
positive validation ages or mandatory destination credit.

[Handoff cases](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/revoked_handoff.rs)
exercise that credit separately. With one four-byte sibling response
held and seven receiver bytes available in total, refuse the second
four-byte delivery. Keep the source pinned. Cancel, revoke, do both
or replace the grant and refill. Raise the receiver limit to eight.
Require the late handoff to return its tentative credit without
delivering. Preserve the sibling's exact ID, output and remaining
access. Cancellation alone leaves the registration valid. Compare
logical receipts between modes at refusal and after settlement.
Run `cargo test -p pgdatalake-core --lib experiment::issued` with
default features and again with `--no-default-features`. Synthetic
registration does not authenticate a live peer.

### Independent requests and simultaneous publication

**2026-12-31 · C2q, isolated Reader.** The
[fanout test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/fanout.rs)
assigns an exact whole-file binding to each synthetic execution
context. Reject an ineligible binding even if that context and file
match. Supply equal four-byte responses for either one path or nine
different paths. For each context require a cold four-byte fetch, a
repeat on the same lease without I/O and a fresh lease with its own
validation. These scripted events have no validation byte cost.

| Readers admitted | First data bytes | Validations | Logical records | Linked records on one path | Separate or unique-path records |
|---:|---:|---:|---:|---:|---:|
| 1 | 4 | 1 | 3 | 3 | 3 |
| 2 | 8 | 2 | 6 | 5 | 6 |
| 8 | 32 | 8 | 24 | 17 | 24 |
| 9 | 36 | 9 | 27 | 20 | 27 |

Check all intermediate counts too. With eight references allowed per
body, the ninth retains a separate body. Two four-byte bodies instead
of nine save 28 payload bytes. The per-file metadata remains. This
comparison excludes the host's context list and allocator overhead.

Stage two cold responses against the same directory revision before
starting competing publication. Compare outside the directory lock.
One commit wins. The other returns stale and releases its staged
charges. The driver stages that same verified demand again against
the winning entry. Equal bytes allow the second commit. A final-byte
difference fences both grants on comparison. The test covers this
explicit retry, with no claim that two remote transfers were avoided.
Run `cargo test -p pgdatalake-core --lib requests::fanout`.

### Funding and fairness

Today a file and each uncovered gap cost 1,024 bytes each in addition
to the uncovered bytes. One publish reservation can cover several gaps
and stay with the file. Keep such receipts intact, including slack until
the last dependent release. Do not split a live grant. Only newly funded,
one-gap fills covering exactly the requested interval may join. Treat
every other fill as independent.

Propose a receipt for each new physical body including its directory
cost, a separate one per scoped extent including its reference and
reverse index, and one for the file header through its last extent.
Fund each new extent independently even within one file. Keep legacy
files on the ordinary path until fully retired.
Precharge bounded directory capacity, policy registrations, lease and
pin slots. Charge allocation capacity, including slack, exactly once.
A proposed local or tracked budget must cover the whole plan before
publication. Roll back partial reservations on any refusal.

```text
 L = sum of covered bytes across live scoped records
 P = sum of distinct live or pinned backing capacities
 H = charged file, extent, reference, index and registration capacity
 R = P + H + other retained allocations + funded unused retention
 E = windows + additional execution grants + other tracked execution
 T = configured tracked total in bytes
 S = floor(T * execution reserve fraction)

 new retention <= max(0, min(T - S - R, T - R - E))
 new execution <= max(0, T - R - E) if R <= T - S, otherwise 0
```

These are upper bounds before reclaim under enabled admission.
[Retention debt](21e-cache-sizing.md#where-headroom-stops-today)
can block both classes even when total bytes remain. Count a
retired pinned body or pending spill in P only once. Count a demand
inside its funded window only once. Fund both sides of IPC, overlapping
replies and verification scratch separately where they allocate.
A tracked projected open starts with a 256 KiB execution window per open
per participant. At 8 GiB and 0.25, S is 2 GiB. With 5 GiB retained
and 2.5 GiB executing, at most 0.5 GiB remains. The fraction is a
configurable starting point. Neither the split nor tracking bounds RSS.
See the [allocation inventory](21a-instance-ranges.md#memory-budget--2026-12-15).

For N approved single-extent files of b bytes, L = N × b, ideal payload
size = b and ideal gross reduction = (N − 1) × b. Subtract incremental
capacity, metadata and slack to estimate net retention. Peak execution
can increase during comparison. With independent bodies count N × b.
Bound per-grant and domain logical bytes, files, edges and total records,
aliases per body, pending work and comparisons per operation even for
one-byte ranges. A full reference list stops linking. Keep a
separate funded copy when the ordinary policy would admit it. Never
reveal a match by refusing only the would-be alias. No unbounded candidate chains.
Choose finite limits before a trial and test both boundaries.

The [host ledger](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/host.rs)
has 1,024 records, leaving one for drain and 32 for execution at this
size. With no other grants, at most 991 records can be occupied by
retention. Three records per unique one-extent file allow only 330 such files.
N equal one-extent files need 2N + 1 physical records before the
independent logical constraints below.
A new metadata receipt can therefore cost more than the body saves.

Use full independent logical prices for **both** admission and victim
selection. Charge the same worst-case slots and capacity against quotas
whether or not comparison succeeds. Maintain that logical constraint
alongside actual funded bytes and slots, including for execution headroom.
When a scoped reference retires during a copy, keep its logical body
charge through its last copy pin even if another grant retains the body.
Reserve identical headroom for a comparison that could retain a retired
body in both arms until the pending operation settles.
Do not spend the difference on extra hits or grants in the first design.
If that constraint cannot cover all competing allocations, do not share.
This trades usable capacity for lower resident memory. Pre-fund additional
bookkeeping within the ceiling or decline the profile. Require observed
parity with the independent control before claiming equivalent behavior.

On pressure walk eligible scoped files oldest first, at most one bounded
sweep. Skip protected pins. Track both actual settled slots and bytes,
including zero payload relief on unlink. Stop when all deficits clear
or decline optional work. Preserve mandatory refusal (`53400`), cancellation
(`57014`), drain capacity and shrink debt. Never reclaim on a timer.
[Admission](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/admission.rs)
and the [front end](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/front.rs)
retain their exact grant, release and replay rules. A lost reply keeps
the same process generation, key, class and size across epoch refresh.
Restore committed records including unknown holders. Settle only on
acknowledgment or confirmed exit of that exact PID and start generation.
Fence an unreadable ledger. A paused cursor can settle with the successor
without acquiring a new data route.

### Disk is a separate decision

Begin with shared spill disabled. On mount or policy change fence new
links and drain existing ones before switching. Today
[private banks](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/spill.rs)
can retain occupied tails until rotation. [Instance segments](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/segments.rs)
bind LHSEG2 verification to scoped identity, length, tag, start, size and
bytes. Never point a different scope at that slot. Where spill remains
independent, count every copy. Keep the single pending spill charged
until completion, decline contending fills and verify promotion anew.
An unlink failure keeps its charge. Missing files yield no reclaimed
space. A cache read failure permits only a still-authorized pinned miss.

Any later shared format needs its own version and owner fencing. Write
and verify data and integrity metadata before committing durable references.
Make reference additions and tombstones replayable. Retire references
durably before recycling an extent after the last pin. Recover only
verified complete records, reconcile orphan storage before crediting
free space and fence ambiguous or removed mounts. Ignore incompatible
indexes on downgrade. No persisted authorization, clocks or decoder state.

## Routing and migration

[SQL diagnostics](../02-sql-surface.md#tracked-cache-memory-2026-12-15)
and the [registered settings](02i-settings-reference.md) remain authoritative
for each build. This historical map lets operators interpret receipts
across [#830](https://github.com/anvai-labs/pgdatalake/pull/830).
Use the names actually registered after loading the module. All five
numeric settings below use kB (1,024 bytes) for bare values.

| At #828 | At #830 | Preserve |
|---|---|---|
| `cache_enabled` and `cache_max_bytes` | `cache_max_bytes_kb` | Off wins and becomes zero. Otherwise carry the size. Zero evicts blocks, bypasses validated ranges and automatic metadata reuse. Independent budgets remain. Explicit validation may still probe |
| `cross_execution_cache` | `range_cache_memory_kb` | Zero purges both private tiers and bypasses shared ranges |
| `disk_cache_max_bytes` | `range_cache_disk_kb` | Zero closes private spill and bypasses shared ranges. Positive private RAM can remain |
| `instance_cache_memory` | `instance_cache_memory_kb` | Startup capacity. Zero can bypass without private fallback |
| `memory_total` | `memory_total_kb` | Reload target. Zero with admission enabled refuses new positive grants. Admission off is a different startup policy |

```text
 optional validated range lease
   block gate closed or private RAM zero ------> bypass retention
   eligible, instance off or private disk zero -> private (NULL address)
   shared selected but unavailable ------------> bypass (empty address)
   shared ready -------------------------------> instance socket
      instance_cache_dirs = 'none' ------------> shared RAM without spill
```

Apply the [eligibility rules](02j-settings-guide.md#cache-capacity)
first. The address diagram describes effective behavior on eligible Linux backends. The
attachment can be absent entirely. One lease keeps one owner selection.
Recheck bypass on candidate, lookup and publish. RESET cannot switch a
bypassed shared cursor into a private fill. Clearing private state never
purges the instance. Release of a pin and clearing counters are distinct.

A future explicit shared, private or off selection could decouple
routing from private sizes. Keep this independent of backing reuse.
Require an exact legacy route mapping for every supported configuration
or refuse conversion. No silent change on upgrade, second writable
spelling or absolute duplicate of the reserve fraction.

1. Inventory startup files, overrides, connection options, pool initialization,
   scripts and saved receipts. Record effective values, units, context,
   source and pending restart in `pg_settings`. Retain old receipt units.
2. Rehearse preload and late load, invalid placeholders, explicit values,
   reload, restart, SET LOCAL, rollback and RESET. At the #830 transition
   explicit new values win. Valid legacy server values can supply preload
   defaults. Invalid or late legacy placeholders fall back to zero. A
   successful placeholder SET alone establishes nothing.
3. Audit `pg_parameter_acl` for both names, SET and ALTER SYSTEM including
   grant options. Reissue only intended rights and verify as each role.
   A former Boolean privilege must not silently become size control.
4. Before any approved opt-in isolate a domain, verify peer compatibility,
   compare shadow decisions and run [the acceptance matrix](21d-payload-tests.md).
   Roll back on any breach. Stop linking, fence old revisions, drain
   outstanding pins and receipts, discard RAM links and return to cold
   independent entries. Restore prior binaries, settings and ACLs together
   after drain and restart if required. Recheck using fresh sessions.
   Never materialize N unfunded copies to undo a link.

## Observable effects and approval

A cheaper fill can change a neighbor's eviction order, grant refusal,
provider checks and error timing. In particular a hit under positive
validation age could conceal a revocation that a miss would expose.
Equal logical charges alone cannot exclude timing channels. Compare a
reader with its peer absent, present and replaced by equal unrelated load.
Probe denied requests, pooled roles, protected statements, queue delay,
small-reader progress, restart, free space and visible statistics.

Keep v1 counters and reset scopes intact. Count delivery only on a
successful scoped read. Restrict new aggregate diagnostics to trusted
operators. Separate logical coverage, distinct payload, overhead, slack,
charged and released receipts, pending and pinned subsets, transfer and
verification peaks, disk occupancy, validation and body attempts and bytes.
Observe transients inside owner operations. Between-request status misses
them. No identity, path, tag, credential, allocation ID or per-user
residency in diagnostics. Review existing grants on backend and global
statistics for leakage through differences.

### Status and remaining capacity

**2026-12-31 · C2t, Linux test build.** A four-byte physical saving
can change two independent observations. The
[paired host tables](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/funding.rs)
supply real `Host::document` and `Limits::retention_available` results.
Compare two authorized four-byte fills at the same load, changing the
second path and the linking limit independently. Total is 16,384 bytes
with 4,096 reserved for execution.

```text
                               records    retained    available
  Logical, all four cases            6       4,104        8,184
  Physical, no match or off          6       4,104        8,184
  Physical, linked match             5       4,100        8,188
```

The complete logical documents agree. Physical accounting would
distinguish a match even without an explicit hit counter. Derive
ordinary offers, refusals and occupancy from logical demand. Keep
physical diagnostics inside the trusted operator boundary. Exposing
only a physical slot count would still disclose the difference.

Separately, the [partitioned socket test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance_tests/owner_loss.rs)
passes the actual status through `global_json`. With 8,192 total and
2,048 reserved, a prefix request for 8,192 can obtain 6,144 bytes
before a fill and 4,092 afterwards. The four-byte file costs 2,052
including metadata. A smaller offer books nothing until the client
obtains a grant. This internal interface observes load even without
linking. The experiment does not attach a linked book to that socket.

[Host status](../../../src/backend/access/lakehouse/instance_cache.c)
can include holder PIDs, starts, counts, debt and drain availability.
[SQL](../../../src/backend/access/lakehouse/lakehouse--0.1.sql)
revokes PUBLIC access to `lakehouse.cache_memory_stats()`. Review
explicit and inherited grants and any downstream exposure of prefix
choices in C3. No SQL role, timing or spill conclusion follows here.
Run `cargo test -p pgdatalake-core --lib status_and_prefix_capacity`.

### One trusted occupancy group

**2027-01-01 · C2z, offline model only.** Model one group whose
explicitly enrolled readers accept that the work of a request can
reflect other members' occupancy. This permits modeling a variable
file walk within that group. It grants no access to another reader's
files, validation history, hit indicators or physical counters.

```text
  host authenticates context and checks exact whole-file grant
       |
       +-- invalid grant, pin or deadline ------------> deny
       |
       +-- authorized, outside the roster or cut ----> independent route
       |                                                no group lookup
       |
       +-- current roster, mutual occupancy accepted
                 |
                 +-- closed or fenced ---------------> refuse
                 |
                 +-- register one scoped reader
                           |
                           +-- own validation and first fill
                           +-- compare complete approved bytes
                           +-- eligible match may share a body
```

The [synthetic host](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/issued.rs) binds
occupancy consent to an authenticated context and a nonzero group
revision. The caller supplies neither membership nor a routing flag.
The host pins one published cut with the installation, database,
tenant, key authority, isolation domain, catalog and storage boundary
of the approved fixture. Only the path, generation, tag and length
may differ between grants in this cut. They still have to match the
individual grant and the exact physical candidate before linking.
A valid file grant alone cannot enroll a context.

Before either route, require current proof, nonzero length and all
required coordinates, including the bucket, path, revision and strong
validators. Zero means unknown even when the grant and request agree.
An absent optional group domain permits independent routing. An
explicit zero domain is malformed. A transform or nonzero validation
age excludes a valid grant from the group.

Choose the route at open. Keep policy in the host and reuse the
existing scoped Reader path after registration. Readers outside the
group must bypass its directory, queue, reservations and status.
Zero fanout still probes. A second domain label in the same owner
still permits a walk over other files. Neither implements isolation.
The model stops at independent routing. It grants no independent hit
and does not implement a separate owner, queue or adapter.

Keep the roster immutable for this host. Close the group and fence
its epoch before replacing the roster. Pending publication and
undelivered copies must fail. Require fresh authority and a new
revision on replacement. Never treat a refusal after group selection
as an invitation to reroute. A real transition must also preserve
outstanding debt, evidence fences and revocation ordering.

### Independent demand under group pressure

**2027-01-01 · C2aa, test only.** Authorization still comes from the
host. Provision one private owner per independent reader. Give that
reader an exact grant per file. Use the same grant checks, pin
validation, copy path and settlement as the group. An unknown
context or pin fails before registration. Never translate a missing
group handle into read authority or retry a group refusal elsewhere.
The fixture provisions disjoint hosts up front. It tests no live
change of membership.

```text
       fixed outer allowance, reserved before opening either host
             |                                      |
    private control + P                     group control + G
             |                                      |
    one context, grants A B C             three enrolled contexts
             |                                      |
    independent first reads               own first reads and probes
    no candidate search                   compare equal whole responses
    own eviction order                    link, shrink, close, settle
             |                                      |
             +---- compare private trace to idle group
```

Hold both reservations until all grants have settled. Group savings,
unused space and delayed refunds cannot change private headroom.
Even a zero link limit would still authorize a candidate search.
The private owner has no comparison policy. Each owner checks its
logical and physical views against its own ceiling. They describe
overlapping allocations, so adding them would double count storage.

This is a fixed-policy [isolation control](21d-payload-tests.md#private-pressure-controls).
It sets no operator default. Keep elastic borrowing within a separately
approved domain as described in [21e](21e-cache-sizing.md#grow-borrow-and-shrink).
Shared scheduling, allocator pressure and end-to-end timing remain open.

### Pressure across separate retention pools

**2027-01-01 · C2ab, untimed Linux tests.** C2aa reserved independent
budgets. The existing partitioned path can give separate local pools
credit from one owner ledger. Compare what the requester observes
at fixed demand before attributing any difference to matching bytes.

```text
                       owner retention headroom
                         /                   \
   staged Arrow batches                       verified private range
   minimum and desired bytes                  exact entry charge
            |                                           |
   smaller offer books nothing                request exact funding
   retry once if sufficient                   reclaim eligible owner data
            |                                           |
   keep complete batches only                 grant -> retain locally
   overflow in original order                 refuse -> skip retention
```

The [prefix request](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance.rs)
funds an ordered [staged scan](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/staged.rs).
It cannot authorize a partial Parquet cache entry. The
[private range path](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/owner.rs)
requests the full price. A local entry held by another pool can
consume the same credit as a resident range that the owner can evict.
Only the latter is available to the owner's reclaim pass.

[These controls](21d-payload-tests.md#partitioned-pressure-controls)
distinguish dependence on aggregate pressure and reclaimability from
dependence on payload equality. A separate key or private eviction
order alone cannot insulate a reader from the common ledger.
Keep pressure domains separate for readers requiring that isolation.
No serving policy, confidential status field, latency tolerance or
new domain is authorized by this experiment.

### Domain allowances

**Proposed RAM contract.** A pressure domain limits whose demand
can change a reader's admission or eviction. [C2aa](#independent-demand-under-group-pressure)
kept the private trace stable with fixed reservations. In
[C2ab](#pressure-across-separate-retention-pools) separate keys still
left offers and GETs sensitive to common credit and reclaim rights.

```text
  host checks context, policy, cut and exact file grant
       | denied or stale -> stop before lookup
       v
  bind one route and revision at open       fixed outer allowance
       |                                       /            \
       +-- independent reader ----------> private owner      |
       |                                  own grants        |
       +-- enrolled group member ---------------------> group owner
                                                        scoped grants
  each owner has its own bytes, slots, queue and eligible victims
```

The host sets [fixed budgets](21e-cache-sizing.md#fixed-domain-budgets)
and owns enrollment, visibility and execution. Only an explicit
[roster](#one-trusted-occupancy-group) permits mutual occupancy
observations. Capacity conveys no read rights. Anvai Lake I/O
validates and fetches each grant's first fill independently. Only
the group may compare eligible completed fills. Keep staged Arrow
prefixes and exact private range charges in the requesting domain.
Never consult another domain's candidates, free space or victims.

On optional refusal skip retention or spill staged overflow in order.
Preserve mandatory errors and cancellation. Never reroute on failure.
On roster replacement fence the old revision, reject pending
publications and undelivered copies, then drain outstanding grants
and pins. Reopen only with fresh authority and a new revision.
Fence uncertain recovery. A statistics reset preserves outstanding
grants, debt and fences.

**Linux test scope.** [C2ac and C2ad](21d-payload-tests.md#remaining-cache-checks)
check fixed allowances and replay pressure offline with two local
socket owners. One represents the group, the other a private reader.
Both use the partitioned protocol. Group enrollment, linked bodies,
live resizing and host authorization remain outside this replay.
The [delivery tracker](06o-portable-advice.md#cache-delivery-tracker)
keeps C2ae timing **HELD** and the C2 exit audit open. No timing run, C3 shadow or
serving change is approved.

**Handoff and cancellation.** Keep every pending reservation and refund
bound to its domain, holder and ledger lineage. Two sockets can issue
the same numeric ID. Never flush one domain's backlog to another.
Recover against a verified continuous table or fence uncertain debt.
A new roster requires fresh authority even after the old book drains.
Cancel each operation in flight. Cancelling a copy alone leaves an
independent fill eligible to publish.

The [interruption controls](21d-payload-tests.md#domain-interruptions-and-queue-progress)
separate three properties. One ledger survives a clean handoff, one
owner progresses while the other is paused, and independent model
work survives group cancellation. A host still needs to establish
its own queue bounds, scheduling and safe takeover.

**Independent routing and observation.** The [A9 preflight](21d-payload-tests.md#a9-independent-reader-controls)
uses the same authenticated context for the group routing decision
and a separately provisioned private grant. An independent route
carries no group handle. Its owner has comparison disabled. A fanout
limit of zero still permits the group to search for a donor and
compare bytes. Keep those operations inside the enrolled group.

Bind authority before any provider request. Reject stale and foreign
registrations without probing the origin. When a current registration
needs a conditional GET, propagate a provider denial or changed object
even when a candidate exists. Keep group demand out of private status
and treat aggregate counters as sensitive even after eviction.

**Limits of a regression check.** Hold the group idle and vary its
resident paths separately from its occupancy. A difference at equal
charge and reclaimability needs investigation even if gross capacity
is unchanged. The [A9 proposal](21d-payload-tests.md#a9-bounded-regression-proposal)
separates those comparisons. Its synthetic inputs exercise arithmetic
only. No timing budget grants the right to observe a private reader.

### Approval before linking

**No serving domain is approved.** Require explicit owner decisions on the
allowlist and trust source, acceptable timing and contention bounds,
revocation latency and cursor policy, spendable capacity, compatibility
and rollback, RAM versus disk and whether B's first transfer must be
avoided. Unset bounds block activation. Keep independent entries where
observations cannot be contained. See the [work ledger](06o-portable-advice.md#shared-range-payloads)
for the stopping points.
