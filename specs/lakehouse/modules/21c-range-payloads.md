# 21c · Can two grants retain one Parquet range?

**2026-12-30 · Design only.** Yes, for a restricted set of complete RAM
fills, if the host can prove the domain and the owner can preserve
independent admission and eviction. Neither prerequisite is established
for a live profile. Keep [21a](21a-instance-ranges.md) in force everywhere.
No SQL switch, default, new right, production path or release change.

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

One-byte probes explain the 12. The added charge exceeds the second
transfer by 47,104 bytes. It includes bookkeeping. At most 2,887,776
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

## Open and delivery

```text
                       Today                         Proposed retention
 A admits, cold    ->  GET A, check, retain A    ->  same, install A -> P
 B admits, cold    ->  GET B, check, retain B    ->  same GET B, compare
                                                    equal: install B -> P
                                                    else: independent B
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
