# Keep immutable Parquet metadata close to the reader

**Experimental 2026-12-30.** [Local study](parquet-descriptor-study.md) · [Contract and safety cases](modules/21b-parquet-metadata.md)
· [Implementation tracker](modules/06o-portable-advice.md#parquet-metadata).
One shared implementation in Anvai Lake I/O serves eligible Arrow readers.
The host remains responsible for policy, visibility and execution.

## Where the work is

```text
Iceberg manifest                     Parquet object
+--------------------+           +-----------------------------------+
| partitions, counts |           | group 0     column A | column B   |
| optional bounds    |---------> | group 1     column A | column B   |
| location, size     |           |    chunks hold dictionary + pages |
+--------------------+           | optional sections at given offsets|
                                 | footer + length + trailer magic   |
                                 +-------------------+---------------+
                                                     |
                                       one parsed file descriptor
                                       +-- schema, orders, writer
                                       +-- group[ordinal]
                                            +-- leaf[physical index]
                                                 +-- stats, encoding
                                                 +-- data locations
                                                 +-- optional offsets
```

The [format](https://parquet.apache.org/docs/file-format/) and
[Thrift schema](https://github.com/apache/parquet-format/blob/master/src/main/thrift/parquet.thrift)
place ordinary row-group and column-chunk descriptors in the footer.
Keep them together. Extra hash tables per group would repeat ownership
and lookup work. Use the existing physical ordinals. Retain optional
[page indexes](https://parquet.apache.org/docs/file-format/pageindex/)
and [Bloom filters](https://parquet.apache.org/docs/file-format/bloomfilter/)
independently when the workload justifies them. Their positions can vary.
A dictionary can cover only part of a chunk. Treat dictionaries and
page headers as data unless a complete representation is proven.

The [writer](../../src/backend/access/lakehouse/core/anvai-io-writer/src/lib.rs)
finishes file metrics and [tests both indexes](../../src/backend/access/lakehouse/core/anvai-io-writer/src/sections_tests.rs).
[Bloom configuration](../../src/backend/access/lakehouse/core/anvai-io-writer/src/bloom.rs)
selects columns and bounds spending. No new file format, sidecar, write
dependency or universal sort order. Audit writer coverage by column and
group before considering clustering or changing emission. A cache cannot
make overlapping bounds selective.

## Read path and responsibility

```text
 FDW            managed adapter          other adopting hosts
  +--------------------+--------------------------+
                       | permitted task, current scope
                       v
         Anvai Lake I/O admission and read lease
                       |
       +---------------+----------------------+
       |                                      |
       v                                      v
  existing byte acquisition              physical metadata
  +-- cached range / direct tail ------> parse or reuse footer
  +-- admitted object generation -----> group bounds by ordinal
  |                                           |
  |                   +-----------------------+----------------+
  |                   v                                        v
  |          selective page indexes                   eligible Bloom
  |          bounds + row locations                    negative proof
  |                   +-----------------------+----------------+
  |                                           |
  +-- data blocks <---- uncovered ranges <----+ keep candidates
          |
          v
     Arrow batches -----> host values, exact checks and execution
```

- **Admission** owns the only provider decision for each eligible open.
  Reuse the [existing lease](../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges.rs).
  Preserve direct, private, recorded, helper and instance distinctions in
  [task preparation](../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_binding/read_task.rs).
  A process-local handle can support narrower reuse without a transferable
  grant. Keep direct lookahead on its original request path until proven.
- **Acquisition** owns length, complete footer bytes, limits and errors.
  Preserve [tail prefetch](../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_parallel.rs)
  and distinguish the exact footer from any preceding payload. Never
  retain a large speculative backing allocation for a small footer slice.
- **Parsing** owns immutable physical metadata. Cache the physical
  `ParquetMetaData` or an equivalently scoped descriptor. Derive Arrow
  schema and binding with current options, including the scoped rule
  that ignores embedded Arrow schema hints. Never retain the reader,
  task, SQL expression, projected column permissions, mask or chosen
  groups. Recheck physical types, IDs, deletes and optional-section
  trust on every use in the [reader](../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs).
- **Selection** requests only required components. A page candidate needs
  [column bounds and matching offset indexes](../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet/pages.rs)
  for physical row alignment. A [Bloom decision](../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet/membership.rs)
  needs the existing writer, type, completeness and cost checks. Cache
  physical evidence, then apply current keys. Never attach a partial
  query-specific page index to the common base footer. Preserve stricter
  paths such as tracked execution that currently decline these shortcuts.
- **Retention** owns admission, accounting, eviction and release. The
  reader can proceed without this optional service. Keep instrumentation
  aggregate and scoped. No new public cache backend abstraction until
  two implementations require it.

## Work shared within an open

**2026-12-31.** [Profile and qualification](parquet-descriptor-study.md#same-build-and-constrained-retention).
Keep one lazy lookup identity in the existing per-open read state.
Its clones have the same immutable handle, object key and length.
A missing or failed pin at first lookup declines reuse for this open.
Each new reader starts empty. The inline slot adds transient space to
the read state in all modes. Off mode skips construction. No new
retention owner, directory reference, authority or validation lifetime.

Every descriptor lookup still checks the current mode, capacity,
complete bytes and resident allocation. A miss takes the current
directory epoch. Optional lookups still key by section. Each page
predicate needs the column type and freshly validated page statistics
only. Share the type descriptor and leave chunk locations and encoding
metadata with the physical column. Rebuild the selection for every
predicate. Move the validated page row ranges into the current window
plan. On an ineligible open move the decoded offsets directly. When
all groups are excluded, reuse the existing physical metadata with
the current Arrow options. Only the first surviving group requires
allocating the private offset matrix and attaching it to a copy of
the file metadata.

## Concurrent readers and writes

```text
           writer finishes bytes -> commit publishes new snapshot
                                      |
                                   host rebind
                                      |
 caller A -- admission --+            |       +-- admission -- caller B
                         v            v       v
                current authorized generation only
                                |
                 probe index under short lock
                     /                      \
           hit, clone pin             absent or loading
                  |                   /               \
                  |             one producer      bounded wait
                  |                  |           or own read
                  |           fetch and parse          |
                  |           outside index lock       |
                  |                  v                 |
                  |       confirm scope and epoch      |
                  |          /                \        |
                  |      publish            discard    |
                  +---------+--------------------------+
                            v
                   each reader binds anew

   reset / retirement -> remove lookup -> last pin drops -> release
```

A load may be shared only after each participant passes its own admission.
Coalesce parsing first. Coalesce provider work only inside an already
permitted domain. Recheck after a wait. Bound both waiters and in-flight
entries, use cancellation-aware waits or immediate independent fallback.
Producer error, unwind, reset or cancellation must free the slot without
publishing a negative grant. Ignore an obsolete completion after clear,
retirement or replacement. Evicting a lookup cannot reclaim a live pin.
Release reservations and run destructors outside directory locks. No
provider, ledger, IPC, host callback or blocking wait under those locks.

Commit, aborted write, object replacement and role revocation can race.
A writer never edits a cached descriptor. The host chooses the snapshot
and applicable epoch. A reader admitted earlier keeps the existing cursor
contract, including conditional misses. Later opens must qualify anew.
A writer-created footer alone cannot populate an authorized reader lookup.

## Data structure choices

| Need | Initial choice | Reason and tradeoff |
|---|---|---|
| Key lookup and eviction | Existing [RecencyMap](../../src/backend/access/lakehouse/core/pgdatalake-core/src/cache/recency.rs) under short mutexes for multi-entry stores | Hash lookup and ordered recency updates, one position per key. Use a bounded slot for a single owner/key. Start with the narrowest owner. Shard by object only after measuring contention. |
| Ordered physical metadata | Immutable shared references and existing vectors | Constant-time ordinal access, one allocation owner. Keep field-ID resolution local to each schema binding. |
| Optional section | Generation, group, leaf, section kind and checked extent | Sparse keys avoid allocating every possible column. Keep independent size and recency. Reject overflow, foreign file references and partial coverage. |
| Raw ranges | Existing ordered interval map and uncovered-span logic | Predecessor lookup and ordered gap walk. Avoid duplicate range fills and preserve conditional reads. |
| Concurrent work | Existing flight coordination where applicable or bounded per-key publication slot | One installed result per key. Duplicate computation under contention is acceptable when a wait could block cancellation. Track it separately. |
| Process boundary | Existing instance byte owner plus backend-local parsed objects | Rust pointers, locks and grants stay local. Account repeated process copies. Evaluate shared serialized metadata only if IPC and copying pay. |

[DashMap](https://docs.rs/dashmap/latest/dashmap/struct.DashMap.html)
shards lookups but its guards complicate coordinated eviction and can
deadlock on reentry. [Moka](https://docs.rs/moka/latest/moka/sync/struct.Cache.html)
offers weighted eviction and frequency-aware admission. Its capacity
policy alone cannot release tracked bytes at the last reader or enforce
the host's reservation before allocation. Neither solves process isolation
or admission. Keep dependencies unchanged. Revisit with lock wait,
hit rate, byte churn, CPU and memory measurements on concurrent readers
and writes using the same correctness suite.

## One retention budget

```text
   tracked total
   +-- execution reserve (protected from retention)
   +-- available retention ceiling
          +-- physical metadata     footer > useful indexes / filters
          +-- data                  reusable ranges > one-pass reads
          +-- existing other users  same accounting and pressure
```

Use existing local capacity and the owner's retention class. Charge
parsed heap size, exact retained input, keys, entry overhead and pins
separately from transient decoder and execution buffers. Use checked
arithmetic, conservative estimates and a hard entry bound. If accounting
or funding is unavailable, skip insertion. A smaller cache is preferable
to hiding memory from the owner. Avoid an extra raw data cache.

The opt-in implementation limits new admissions to 13% of the block
budget and at most 4,096 entries. The initial ceiling was 10%. Raw data can borrow the entire unused
share. The reader charges the library's physical size estimate, exact
owned input, scope bytes and a conservative 2 KiB per entry for keys and
indexes. These are estimated retained bytes, not allocator RSS. Memory
pressure can refuse admission. A mode change or clear fences publication,
and a capacity reduction that no longer fits retires the directory.
Concurrent misses parse independently and publish once. No waiter
depends on another backend, and no process shares Rust pointers.

The existing atomic mode check can also decline a lookup when the
allowance is below the fixed entry charge. Refresh it under the same
lock as a resize or mode change. Keep the configured mode in the
directory. The hint can only decline work.

An optional section cannot displace a footer. Count outstanding footer
bytes separately within the live charge, including retired footers
until their last reader releases them. If the remaining allowance
is below the fixed entry charge, no section can be resident or admitted
under that budget. Skip the section identity and lookup lock. Check
afresh on each demand. Subtracting all live bytes here would hide
resident section hits and prevent one section from replacing another.
The two atomic reads can race with resize, publication or release.
A stale rejection costs a parse. A lookup that proceeds still checks
capacity and mode under the lock.

On a miss use the existing cost formula with zero decoded bytes as a
lower bound. Compare that cost with the most room an eviction could
make. Subtract outstanding charges from the ceiling after excluding potentially
reclaimable bytes. For a footer these are all resident bytes. For an
optional section they are only resident section bytes. Track that
subtotal under the same lock on insertion, eviction, retirement and
reset. Never count a retired pin as reclaimable. If all 4,096 slots
hold footers, a new section also has no possible slot.

This constant-time check deliberately treats pinned residents as
potential victims. Only the later admission walk knows which are
idle. If the lower bound cannot fit, skip sizing and publication.
On this path the decoder takes ownership of a validated offset index
without a clone. Check column bounds independently. A later lookup
can observe a released pin or larger budget. Continue the ordinary
parse and decode in every case of refusal.

A candidate lookup first takes a temporary reference without updating recency.
Compare the exact bytes outside the lock. Reacquire the lock and
use reference identity to confirm and promote that entry in one
map operation. A replacement under the same key cannot pass this
check while the original allocation is pinned. This adds one short
lock acquisition on matches and avoids refreshing stale entries.

Publication uses the existing capacity check to reject infeasible fills
before requesting credit or copying parser input. Run the same
admission plan again after funding. The first pass only inspects
eligible victims. The second collects the current victims and unlinks
them atomically. No directory lock spans a funding call or input copy.

Under pressure, compare the incoming cost with **charged** bytes. A
retired reader can still hold bytes outside the resident directory.
Walk the two existing recency indexes from oldest to newest, skipping
entries held by readers. An optional entry can reclaim only optional
entries. A footer tries those first and can then use idle footers.

```text
                         bytes or slot needed
                                  |
                 optional LRU -> footer LRU (footer request only)
                                  |
               enough idle victims under the directory lock?
                 /                                  \
               no                                    yes
        preserve both queues                 unlink selected keys
        serve ordinary parse                  release outside lock
                                                        |
                                        recheck epoch, key, caps
                                            /              \
                                      bypass             publish
```

A hit or admission with spare capacity needs no victim walk. A pressured
attempt examines at most 4,096 positions per pass. Only the second
pass keeps a temporary key reference per candidate. No second pin
registry or background worker is needed. A racing publisher, clear or resize can still win during
release. The caller already has its parsed result and never waits
for a reader to relinquish a pin.

The optional tier uses a second recency index under the same accounting
lock. Its entries cannot displace footers. A footer can displace either
kind. Each key adds group, leaf, offset, section kind and the physical
type where decoding uses it. Equality checks the entire input and its
length. Offset vector capacities are charged directly. Reserve two
blocks per decoded split block and 32 bytes per encoded byte for eligible
fixed-width column indexes, plus the input and entry charges above.
Unmeasured auxiliary types stay on the existing decoder.

The [capacity study](parquet-descriptor-study.md) compares 0%, 5%,
10%, 13% and 20% on a fixed budget. Only the test build can override
the percentage. There is no dedicated allocation or new setting. Shed
one-pass data first under scan pressure, then low-value auxiliary entries.
Retain reusable footers preferentially within the target, including
after data eviction. Permit cold or large footers to lose to hot ranges.
A useful ranking compares observed reuse and avoided work per charged
byte. Measure parse CPU, origin requests and bytes separately before
assigning weights. No hard floor or new operator control. Never bypass
an execution reserve, a disabled cache or an explicit clear.
