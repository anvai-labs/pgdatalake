# 21b · Reusing Parquet metadata

**2026-12-30 · Experimental, off by default.** [Delivery tracker](06o-portable-advice.md#parquet-metadata)
and [implementation design](../ADR-parquet-metadata.md). The [local study](../parquet-descriptor-study.md)
qualifies an opt-in reader. Permissions, SQL semantics, existing defaults
and consumer pins stay unchanged.
Use the existing read when additional reuse is unavailable. A failed
mandatory read or check remains an error.

## Dependencies and authority

Read the contracts in this order. A later stage cannot repair a failed
earlier check. In a disagreement use the stricter existing contract and
stop the new optimization.

| Input | What 21b can use | What must be decided again |
|---|---|---|
| [09](../09-security.md) and [03c](03c-managed-rls.md) | Current host admission and required inputs | SQL privileges, masking, RLS, exact evaluation and errors |
| [06b](06b-scoped-read-handoff.md) and [06c](06c-governed-published-read.md) | Pinned files, schema and execution binding | Membership, applicable deletes, visibility and overlay |
| [23](../23-reader-reuse.md) and [21](../21-cache-performance-plan.md) | Existing authorized handle or validated object lease | Eligibility and proof for this open |
| [05e](05e-parquet-auxiliary-data.md) and [06r](06r-scan-predicates.md) | Physical facts from the admitted object | Field mapping, optional evidence eligibility, predicates and projection |
| [21a](21a-instance-ranges.md) and [06m](06m-scan-helpers.md) | Retention credits and bounded request windows | Current capacity, cancellation, worker-local admission |
| [06l](06l-scan-controls.md#scan-evidence) and [08d](08d-join-cardinality.md#implementation-gates) | Scoped observations with units and uncertainty | Host costing, scheduling and any decision to change plans |

```text
  host checks table, columns, execution identity and policy
                         |
              snapshot + delete membership
                         |
         permitted manifest exclusion? ---- yes ---> skip file
                         | no
              mandatory object admission
                         |
          +--------------+---------------+
          |                              |
  authorized footer bytes        qualified same-generation pin
          |                              |
          +-- physical metadata lookup --+
                         |
           bind current schema by field ID
                         |
           group bounds -> optional indexes -> demanded ranges
                         |
              typed Arrow record batches
                         |
     host conversion, exact SQL, security and visibility
```

Protected group hints retain every required file open, including a file
disjoint from policy. Preserve the six-file loss test in
[03c](03c-managed-rls.md#regression-controls), fallback on unsupported v3
and all staged records. A permission to use a group hint gives no
permission to infer file absence, serve a count or install a row mask.
An ordinary FDW can still skip a file with independent manifest proof.
No protected hint or planner option changes by default.

## Who can use what

The unit of physical identity is an object generation. The unit of access
is an authorized operation. Keep the caller's rights in the host. Never
attach a list of allowed users to the object cache. Such a list would
need transactional updates for role membership, grants, security contexts,
views, policies, column changes, credentials and encryption keys.

| Situation | Required disposition |
|---|---|
| Two roles share a storage mapping but have different SELECT grants | Each host checks the actual role and referenced columns on execution. A denied statement cannot consult the cache to discover values, bounds or presence. |
| SELECT on A only, predicate on B | Require access to B under the host's execution rules before considering B's statistics. A denied reference must fail even when the cache could prove an empty answer. |
| Host policy or delete evaluation needs a hidden field | Only the trusted host may request the extra input for that purpose. Exclude it from user output, reusable predicate evidence and diagnostics. If the adapter cannot separate these uses, decline the optimization. |
| Masked value, changed policy or security barrier | Recheck in the host. Decline hints that can disclose a hidden physical value, selectivity or error order. Never share a decision bitmap across calls. |
| Different storage principal, root, tenant, key authority or restricted column decryption | Require independent admission. Never reuse another principal's decrypted metadata or infer a column key grant from a footer grant. Unsupported encryption or incomplete authority bypasses the new cache and retains existing errors. |
| Same path after append, rewrite, compaction, rename or delete | Reconcile the new snapshot, schema, partition spec, write epoch and deletes. Old physical facts confer no membership. No uncommitted writer may publish a cache entry for a future reader. |

A trusted engine can read a physical footer that describes additional
columns when existing authority permits that read. Keep it private to the
engine. A wrapper that exposes the whole descriptor or cannot enforce
the required scope must stay on its existing path. Restrict diagnostics
to permitted aggregates. Even timing or a change in byte ranges can reveal
selectivity. Respect the protected hints switch and any stricter host policy.

## Generation contract

1. Reuse the existing authority partition and immutable identity in
   [range admission](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges.rs).
   Include table, snapshot, schema, object, verified length and accepted
   strong validator, with any additional key or interpretation context.
   No path-only, role-only or ETag-only key. A matching digest is a
   lookup accelerator. Verify exact identity or actual bytes before use.
2. First permit local parse reuse **after** the ordinary acquisition of
   the complete footer. Require identical parser inputs, file length and
   interpretation. This preserves direct lookahead, no-cache, budgeted,
   recorded and bound reads. Bypass any unsupported mode. A byte match
   cannot waive a provider request required for that open.
3. Skipping acquisition needs a separate proof through the existing lease.
   The first successful demanded read may establish the pin. Validate a
   retained candidate with the existing conditional body probe or an
   already eligible grant. HEAD alone cannot establish body or decryption
   access. Use `parquet_validation_ttl_sec` where it already applies.
   Zero still requires the current check. Never use the Iceberg metadata
   timer, refresh a grant on hit or extend it to a bound root by inference.
4. Bind all admitted components and all subsequent misses to the same
   generation. Use the existing conditional reads, exact length and
   response checks. On mismatch reject the affected immutable open. A
   denial, deletion, corruption, cancellation or provider error must never
   be repaired by a stale hit. Follow existing failure fences. Separate
   authority loss from proven representation change and from eviction.
5. Never persist a grant, a storage handle, credentials or a raw pointer
   in shared cache payloads. A worker obtains its own authority. A
   leader may coordinate demand and in-flight reads under the established
   scope. Neither worker alignment nor a cache hit transfers permission.

## Evidence and rollout

The first PostgreSQL pass observes what reuse could save while the
ordinary reader still supplies the answer. Record logical opens,
footer acquisition and parse attempts, eligible matches, bypasses,
admissions, evictions, retained and pinned bytes. Keep origin requests,
validation probes, actual bytes and CPU separate from cache events.
An incomplete pass cannot supply whole-scan evidence. Missing means
unknown. Never infer fewer GETs from fewer parses.

With `lakehouse.read_profile` enabled, the privileged memory diagnostic
reports thread-local `parquet_metadata` counters. `opens` counts consumed
declared-length footers after acquisition, `footer_bytes` their exact input
including trailers, `parses` physical decode attempts and `parsed` successful
decodes. The generic Arrow builder, HEAD-derived lookahead and discarded
speculation are outside this scope. The same manifest-length gate covers
serial and speculative consumers, including optional sections. Reset with the read profile where available.

### Work per open

With profiling enabled the same privileged diagnostic also counts
identity construction attempts (`identities`), directory acquisitions
for probe and confirmation (`lookup_locks`), publication sizing attempts
(`sizing_attempts`) and parser input copied after funding
(`input_copy_bytes`). A later publication race can still lose. Exclude
locks for publication, raw blocks and statistics. No wait time is inferred.

For page decisions, `offset_locations_copied` counts validated locations
cloned for the decoder, including on a miss that tries retention.
`page_columns_built` counts accepted per-page statistics records,
`predicate_groups` counts groups reaching the page predicate and
`decoder_group_copies` counts row groups copied into a file descriptor
to attach a private page index. These page counters cover the page
decision path even with retention off. They measure work attempted
even if selection later declines. They do not count all allocations.
Transfer validated row ranges into the current page plan. Build a
private decoder index only when a group survives. Empty selections
still bind the current Arrow options and projection. See the
[resize and recovery controls](../parquet-descriptor-study.md#resize-and-recovery).

The [same-build study](../parquet-descriptor-study.md#same-build-and-constrained-retention)
keeps the strict controls and the existing 13% admission ceiling.
The [broader comparison](../parquet-descriptor-study.md#broader-local-qualification)
adds nullable multi-column projections, disjoint ranges and separate
local failure controls. A successful validation probe cannot authorize
a later read of a different generation. A retention refusal must leave
the current parse usable and existing pins charged. Ordinary opens with
a read budget remain outside the descriptor path.

For [AWS Emulator qualification](../parquet-descriptor-study.md#aws-emulator-qualification),
separate direct PostgreSQL S3 reads from requests relayed by the test SDK.
Only the relay observes the file and validator for each probe. A Glue
pointer check does not establish permission. The host must still
authorize access even when the emulator serves a denied catalog request.
Keep modeled request and compute charges separate from provider bills.

The [adapter checks](../parquet-descriptor-study.md#credential-rotation-and-competing-writes)
cover credential replacement, conditional writers and an unread trailer.
Require a fresh scope after the host changes credentials. A successful
trailer response cannot authorize a later range from another generation.
On a failed probe, check the provider status and release of pins before
repairing the object. A disconnected relay alone cannot prove rejection.

For [concurrent failures](../parquet-descriptor-study.md#concurrent-failures-and-recovery),
check the unaffected reader independently. Require its complete typed
result and successful validation while the other scan is denied or
waiting for a reply. Verify pin release, recovery on the same connection
and retention charges at both budgets. Direct S3 diagnostics count
probes per backend. Only report per-file coverage where the relay
observes the individual successful probes.

### Experimental physical descriptors

`lakehouse.parquet_metadata_cache` defaults to `off`. With `shadow` the
reader retains and compares, then parses normally. With `footer` a match
reuses only the Parquet descriptor. Enable `read_profile` to see `matches`,
`hits` (parses saved), `admissions`, pressure `evictions`, identity or
input `bypasses` and lost publication races (`duplicate_loads`).
`parquet_retention` reports entries, resident, pinned and total charged
bytes at sampling time. Pinned and resident overlap. These charges share
`cache_max_bytes_kb` with `block_cache` and consume retention credit where
the owner applies. A zero limit retires lookups and bypasses reuse in
all modes. Live pins keep their charges until released.
An allowance below the fixed 2 KiB entry charge also retires the
directory and fences unpublished misses. Skip descriptor identity
construction and lookups while that limit holds. Keep the selected
mode, ordinary byte cache and validation rules. Restoring capacity
allows a fresh admission and cannot revive an old miss. At a larger
limit, exclude retired charges from available capacity. For optional
sections also exclude the charge of every resident footer. If live
footers alone leave less than the fixed 2 KiB, skip the optional
lookup before requesting its identity or taking the directory lock.
Count retired footers through the last pin. Recheck on every demand
so a release can restore eligibility without a resize or reset.
This shortcut can only select ordinary parsing. When
input, scope and fixed cost alone cannot fit even with all eligible
residents reclaimed, skip sizing the decoded object. Keep parsing,
validating and binding the current inputs. A private offset index
can move to the decoder when lookup declines retention. This decision
cannot disable a later hit or admission after release. See the
[pressure checks](../parquet-descriptor-study.md#retired-pins-and-footer-priority).

A key match alone must not change eviction order. Compare the exact
parser input outside the lock. Promote only the same resident allocation
after the comparison. On mismatch or retirement parse normally. Apply
this rule to both footers and optional sections.

Before requesting retention credit or copying input, decline a stale
miss, duplicate key or admission that cannot reclaim enough idle
capacity. This check reserves nothing. Repeat it under the directory
lock after funding, including the current pin and victim checks.
A newly pinned entry must survive. Losing a race after funding can
still cost a reservation and a copy.

When enabled, the directory can admit descriptors up to 13% of the
[per-backend Anvai Lake I/O block cache](02j-settings-guide.md#cache-capacity),
rounded down to whole bytes
and still limited to 4,096 entries. This is a ceiling on estimated
charges. Raw blocks can use the entire unused amount. A resize may
leave existing pins temporarily above the new limit. They stay charged
and prevent new admissions until enough readers release them.

```text
PostgreSQL shared_buffers                  separate, unchanged
Lakehouse block cache per backend         256 MiB by default
  +-- live Parquet descriptors             at most 33.28 MiB at admission
  +-- immutable raw blocks                 total minus live charges
Lakehouse private range cache             separate budget
Lakehouse shared range cache              separate budget
```

Use total outstanding charges to calculate the shortfall, including
retired pins. Under pressure select only idle victims, optional entries
first. An optional insertion cannot evict a footer. If no eligible set
can supply both the slot and the bytes, decline without unlinking
anything. Release outside the directory lock and recheck before
publication. A racing reset, resize or insertion can prevent publication
even after a feasible eviction. The ordinary parse remains usable.

The shared Rust entry point is `BlockCache::set_metadata_mode`.
Cross-handle remote reuse requires the existing successful range lease
and validator. Otherwise a handle without a lease can match only its own
remote scope. Local immutable roots keep the block cache scope. A failed
or unpinned lease bypasses. Exact bytes and length must still agree.
The decoder always binds the current Arrow schema, projection, deletes
and predicates. The generic Arrow builder, including budgeted opens,
does not participate. No request savings are assumed.

The experimental `full` setting adds demanded offset indexes, Boolean
and integer column indexes, and trusted split-block Bloom filters.
`offset_hits`, `column_hits` and `bloom_hits` count physical decode
reuse separately. The reader still validates extents, compares bytes,
checks row locations and column bounds, and tests current predicates.
Unsupported or unprofitable indexes continue down the ordinary path.
Cache hits never carry a row selection. The decoder takes ownership
of offset vectors, so a hit there still copies the vector.
No optional read is scheduled to populate the cache. Avoid retaining
a common single-page offset list and column indexes that cover a single
page. A one-page chunk offers no within-group split. The compact list
prefix only declines caching. It cannot establish validity or skip
decoding.

The local PostgreSQL qualification uses
[FDW admission](../../../src/test/lakehouse/fixtures/fdw-file-open-admission-check.py),
[shared ranges](../../../src/test/lakehouse/fixtures/data-age-check.py)
and [protected projection](../../../src/test/lakehouse/fixtures/managed-rls-projection.py).
A new worker sees its own parsed directory. Only the existing instance
byte path can satisfy a different worker's read. The fixture compares
zero and positive TTLs with the existing write-epoch restrictions.
The fork and stock 19 export the diagnostic implementation. Stock
17 and 18 omit it. On those versions the fixture checks results,
plans, requests, error codes and permissions directly. Only builds
exporting the diagnostic supply evidence about parse and pin counts.

The [catalog append fixture](../../../src/test/lakehouse/fixtures/table-answers-other-engine-check.py)
runs as `CASES=parquet_commit` with the existing CI catalog setup.
Use `--stock` for the stock adapter. Two independent FDW readers with
`off` and `full` each warm a snapshot and pause a serial cursor after
one row. A third connection appends through the FDW. Check REST parentage,
file inventory, completion on the old snapshot and two fresh reads of
the child with duplicate values and NULLs. Disable table-answer reuse
where supported and keep strict data validation. On builds with counters,
require warm hits only inside a snapshot, including for unchanged files.
This tests a commit between fetches. It does not exercise concurrent
replacement during a provider request or qualify a live deployment.

Require these controls before enabling each path.

- Test shared code without PostgreSQL. Compare fork and stock FDW and
  eligible managed paths against disabled controls. Preserve exact
  rows including duplicates, types, NULLs, deletes, errors and rescan
  behavior. Check scoped and speculative opens as well as ordinary ones.
- Run same-object/different-column, revoke/regrant, policy change,
  credential rotation, disjoint missing file and changed validator
  cases with warm caches. Repeat with concurrency, cancellation and
  pressure. Preserve strict validation at zero and the existing upper
  age on eligible reads.
- Compare sorted and overlapping layouts, missing indexes, partially
  indexed files, malformed optional sections and actual read failures.
  Include positional, equality and vector deletes, field evolution,
  unsupported types, short LIMIT and full consumption.
- Compare raw range reuse, parsed reuse, auxiliary reuse and pressure
  separately. Report cold and warm first-row and completion time,
  provider operations, bytes, CPU, memory and tail behavior. Separate
  one reader from concurrent independent callers and shared helpers.
  Use the existing SF10 pins and exact result checks for workload
  qualification under [the reservation rule](../RULES.md#102-reserving-shared-machines-owner-2026-12-27).
  Local correctness or a lower request count cannot justify a speed claim.
- Withdraw the affected optimization on uncertainty. Clear or retire
  its entries under existing cache lifecycle controls. Keep the baseline
  available. No new TTL, preferences wire, planner authority or implicit
  Python or ProximaDB adoption.
